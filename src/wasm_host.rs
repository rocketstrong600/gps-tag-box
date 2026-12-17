//! Sandboxed `wasmi 2.0.6` host for `box_logic.wasm` + pure-Rust HTTP OTA hot-swap.
//!
//! Guest ABI contract (`WASM_ABI_VERSION == 1`):
//! - `memory` (exported linear memory)
//! - `abi_version() -> u32`
//! - `alloc(len: u32) -> u32`
//! - `dealloc(ptr: u32, len: u32)`
//! - `handle(ptr: u32, len: u32) -> u64` (packed `(out_ptr << 32) | out_len`)
//!
//! Input is postcard-encoded `GuestInput`; output is postcard-encoded `Vec<HostAction>`.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use box_proto::wasm_abi::{
    decode_postcard, encode_postcard, GuestInput, HostAction, WASM_ABI_VERSION,
};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use wasmi::{
    Config as WasmConfig, Engine, Linker, Memory, Module, Store, StoreLimits, StoreLimitsBuilder,
    TypedFunc,
};

/// Compiled fallback `box_logic.wasm` bundled into the host binary so a freshly
/// flashed box always boots with working Pin 3 + curse logic even with zero network.
/// Vendored from gps-tag-server by `scripts/update-logic-wasm.sh`; provenance in
/// `assets/box_logic.wasm.txt`.
const EMBEDDED_WASM: &[u8] = include_bytes!("../assets/box_logic.wasm");

/// Hard cap on linear memory a guest instance may allocate (4 MiB on 128 MiB EC21).
const MAX_GUEST_MEMORY_BYTES: usize = 4 * 1024 * 1024;
/// Hard cap on a single `Vec<HostAction>` payload returned by `handle()`.
const MAX_OUTPUT_BYTES: usize = 1024 * 1024;
/// Hard cap on an OTA `.wasm` download (2 MiB; `box_logic.wasm` is ~51 KiB).
pub const MAX_OTA_WASM_BYTES: usize = 2 * 1024 * 1024;
/// Fuel budgets per call (prevents runaway loops from stalling the box).
const INIT_FUEL: u64 = 10_000_000;
const HANDLE_FUEL: u64 = 5_000_000;
const DEALLOC_FUEL: u64 = 500_000;

struct StoreState {
    limits: StoreLimits,
}

struct LoadedModule {
    bytes: Vec<u8>,
    sha256: String,
    store: Store<StoreState>,
    memory: Memory,
    alloc: TypedFunc<u32, u32>,
    dealloc: TypedFunc<(u32, u32), ()>,
    handle: TypedFunc<(u32, u32), u64>,
}

impl LoadedModule {
    fn from_bytes(engine: &Engine, bytes: Vec<u8>) -> Result<Self, String> {
        let sha256 = hex_sha256(&bytes);
        let module = Module::new(engine, &bytes)
            .map_err(|e| format!("failed to compile wasm module: {e}"))?;

        let limits = StoreLimitsBuilder::new()
            .memory_size(MAX_GUEST_MEMORY_BYTES)
            .instances(1)
            .tables(2)
            .build();
        let mut store = Store::new(engine, StoreState { limits });
        store.limiter(|state| &mut state.limits);
        store
            .set_fuel(INIT_FUEL)
            .map_err(|e| format!("failed to set init fuel: {e}"))?;

        // Pure computation sandbox: zero host imports exposed to the guest.
        let linker = Linker::<StoreState>::new(engine);
        let instance = linker
            .instantiate_and_start(&mut store, &module)
            .map_err(|e| format!("failed to instantiate wasm module: {e}"))?;

        let memory = instance
            .get_memory(&store, "memory")
            .ok_or_else(|| "wasm guest missing exported 'memory'".to_string())?;
        let abi_version = instance
            .get_typed_func::<(), u32>(&store, "abi_version")
            .map_err(|e| format!("wasm guest missing 'abi_version': {e}"))?;
        let alloc = instance
            .get_typed_func::<u32, u32>(&store, "alloc")
            .map_err(|e| format!("wasm guest missing 'alloc': {e}"))?;
        let dealloc = instance
            .get_typed_func::<(u32, u32), ()>(&store, "dealloc")
            .map_err(|e| format!("wasm guest missing 'dealloc': {e}"))?;
        let handle = instance
            .get_typed_func::<(u32, u32), u64>(&store, "handle")
            .map_err(|e| format!("wasm guest missing 'handle': {e}"))?;

        let ver = abi_version
            .call(&mut store, ())
            .map_err(|e| format!("guest abi_version() trapped: {e}"))?;
        if ver != WASM_ABI_VERSION {
            return Err(format!(
                "ABI version mismatch: host expects {WASM_ABI_VERSION}, guest reports {ver}"
            ));
        }

        Ok(Self {
            bytes,
            sha256,
            store,
            memory,
            alloc,
            dealloc,
            handle,
        })
    }

    fn call_handle(&mut self, input: &GuestInput) -> Result<Vec<HostAction>, String> {
        let in_bytes =
            encode_postcard(input).map_err(|e| format!("failed to encode GuestInput: {e}"))?;
        let in_len = u32::try_from(in_bytes.len())
            .map_err(|_| "GuestInput exceeds u32 length".to_string())?;

        self.store
            .set_fuel(HANDLE_FUEL)
            .map_err(|e| format!("set_fuel failed: {e}"))?;

        let in_ptr = self
            .alloc
            .call(&mut self.store, in_len)
            .map_err(|e| format!("guest alloc({in_len}) trapped: {e}"))?;
        self.memory
            .write(&mut self.store, in_ptr as usize, &in_bytes)
            .map_err(|e| format!("guest memory.write failed: {e}"))?;

        let handle_res = self.handle.call(&mut self.store, (in_ptr, in_len));

        // Always reclaim the input slice; treat cleanup failure as an instance failure (R7).
        let in_dealloc_res = self
            .store
            .set_fuel(DEALLOC_FUEL)
            .map_err(|e| format!("set_fuel(dealloc in) failed: {e}"))
            .and_then(|()| {
                self.dealloc
                    .call(&mut self.store, (in_ptr, in_len))
                    .map_err(|e| format!("guest input dealloc trapped: {e}"))
            });

        let packed = handle_res.map_err(|e| format!("guest handle() trapped: {e}"))?;
        in_dealloc_res?;
        if packed == 0 {
            return Err("guest handle() returned 0 (decode/encode failure)".to_string());
        }

        let out_ptr = (packed >> 32) as u32;
        let out_len = (packed & 0xFFFF_FFFF) as u32;
        if out_len as usize > MAX_OUTPUT_BYTES {
            return Err(format!(
                "guest returned oversized output ({out_len} bytes > {MAX_OUTPUT_BYTES})"
            ));
        }

        let mut out_bytes = vec![0u8; out_len as usize];
        let read_res = self
            .memory
            .read(&self.store, out_ptr as usize, &mut out_bytes);

        let out_dealloc_res = self
            .store
            .set_fuel(DEALLOC_FUEL)
            .map_err(|e| format!("set_fuel(dealloc out) failed: {e}"))
            .and_then(|()| {
                self.dealloc
                    .call(&mut self.store, (out_ptr, out_len))
                    .map_err(|e| format!("guest output dealloc trapped: {e}"))
            });

        read_res.map_err(|e| format!("guest memory.read failed: {e}"))?;
        out_dealloc_res?;
        decode_postcard::<Vec<HostAction>>(&out_bytes)
            .map_err(|e| format!("failed to decode Vec<HostAction>: {e}"))
    }
}

pub struct WasmHost {
    engine: Engine,
    wasm_path: PathBuf,
    active: LoadedModule,
    consecutive_traps: u8,
}

impl WasmHost {
    /// Load `<data_dir>/logic.wasm` if present and valid, falling back to the
    /// built-in `EMBEDDED_WASM` compiled into `gps-tag-box`.
    pub fn open(data_dir: impl AsRef<Path>) -> Result<Self, String> {
        let mut config = WasmConfig::default();
        config.consume_fuel(true);
        let engine = Engine::new(&config);
        let wasm_path = data_dir.as_ref().join("logic.wasm");

        let active = if wasm_path.exists() {
            match std::fs::read(&wasm_path)
                .map_err(|e| format!("read {}: {e}", wasm_path.display()))
                .and_then(|bytes| LoadedModule::from_bytes(&engine, bytes))
            {
                Ok(m) => {
                    tracing::info!(
                        "loaded persisted box_logic.wasm ({}) from {}",
                        short_sha(&m.sha256),
                        wasm_path.display()
                    );
                    m
                }
                Err(e) => {
                    tracing::warn!(
                        "persisted {} invalid ({e}); falling back to embedded box_logic.wasm",
                        wasm_path.display()
                    );
                    LoadedModule::from_bytes(&engine, EMBEDDED_WASM.to_vec())?
                }
            }
        } else {
            let m = LoadedModule::from_bytes(&engine, EMBEDDED_WASM.to_vec())?;
            tracing::info!(
                "loaded embedded box_logic.wasm ({}, {} bytes)",
                short_sha(&m.sha256),
                m.bytes.len()
            );
            m
        };

        Ok(Self {
            engine,
            wasm_path,
            active,
            consecutive_traps: 0,
        })
    }

    pub fn sha256(&self) -> &str {
        &self.active.sha256
    }

    /// Dispatch a `GuestInput` to the active WASM guest.
    /// Returns `(actions, recovered)` where `recovered == true` means the guest trapped
    /// and was freshly re-instantiated (caller should replay authoritative curses/ribbon cfg).
    pub fn handle(
        &mut self,
        input: &GuestInput,
        recovery_init: &GuestInput,
    ) -> (Vec<HostAction>, bool) {
        match self.active.call_handle(input) {
            Ok(actions) => {
                self.consecutive_traps = 0;
                (actions, false)
            }
            Err(e) => {
                self.consecutive_traps = self.consecutive_traps.saturating_add(1);
                tracing::error!(
                    "wasm guest error (trap #{}): {e}; re-instantiating guest",
                    self.consecutive_traps
                );
                // If a persisted OTA module traps repeatedly (>=3 consecutive traps), fall back
                // to the known-good embedded module instead of looping forever (R4).
                let fallback_to_embedded =
                    self.consecutive_traps >= 3 && self.active.bytes.as_slice() != EMBEDDED_WASM;
                let bytes = if fallback_to_embedded {
                    tracing::warn!(
                        "persisted wasm trapped {} times in a row; falling back to embedded box_logic.wasm",
                        self.consecutive_traps
                    );
                    let _ = std::fs::remove_file(&self.wasm_path);
                    EMBEDDED_WASM.to_vec()
                } else {
                    self.active.bytes.clone()
                };
                match LoadedModule::from_bytes(&self.engine, bytes) {
                    Ok(mut fresh) => match fresh.call_handle(recovery_init) {
                        Ok(init_acts) => {
                            self.active = fresh;
                            if fallback_to_embedded {
                                self.consecutive_traps = 0;
                            }
                            (init_acts, true)
                        }
                        Err(init_err) => {
                            tracing::error!("guest recovery Init failed: {init_err}");
                            // Last-resort embedded fallback if recovery Init failed on an OTA module.
                            if !fallback_to_embedded
                                && self.active.bytes.as_slice() != EMBEDDED_WASM
                            {
                                if let Ok(mut emb) =
                                    LoadedModule::from_bytes(&self.engine, EMBEDDED_WASM.to_vec())
                                {
                                    if let Ok(emb_acts) = emb.call_handle(recovery_init) {
                                        let _ = std::fs::remove_file(&self.wasm_path);
                                        self.active = emb;
                                        self.consecutive_traps = 0;
                                        return (emb_acts, true);
                                    }
                                }
                            }
                            (Vec::new(), false)
                        }
                    },
                    Err(re_err) => {
                        tracing::error!("guest re-instantiation failed: {re_err}");
                        (Vec::new(), false)
                    }
                }
            }
        }
    }

    /// Verify SHA-256, compile, instantiate, smoke-test with `init_input`,
    /// atomically persist to `<data_dir>/logic.wasm`, and hot-swap the active module.
    /// On any error, the previously running module stays active untouched.
    pub fn stage_and_swap(
        &mut self,
        bytes: Vec<u8>,
        expected_sha256: &str,
        init_input: &GuestInput,
    ) -> Result<(String, Vec<HostAction>), String> {
        let actual = hex_sha256(&bytes);
        let expected = expected_sha256.trim().to_ascii_lowercase();
        if actual != expected {
            return Err(format!(
                "SHA-256 mismatch: expected {}, got {}",
                short_sha(&expected),
                short_sha(&actual)
            ));
        }

        let mut candidate = LoadedModule::from_bytes(&self.engine, bytes)?;
        let init_actions = candidate
            .call_handle(init_input)
            .map_err(|e| format!("new wasm failed Init smoke test: {e}"))?;

        // Fail OTA swap if atomic disk persistence fails so reboot can never silently revert (R6).
        persist_atomic(&self.wasm_path, &candidate.bytes)
            .map_err(|e| format!("failed to persist OTA wasm to {}: {e}", self.wasm_path.display()))?;

        self.active = candidate;
        self.consecutive_traps = 0;
        Ok((actual, init_actions))
    }
}

fn persist_atomic(path: &Path, bytes: &[u8]) -> Result<(), String> {
    use std::io::Write;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let tmp = path.with_extension("wasm.tmp");
    {
        let mut f = std::fs::File::create(&tmp).map_err(|e| e.to_string())?;
        f.write_all(bytes).map_err(|e| e.to_string())?;
        f.sync_all().map_err(|e| e.to_string())?;
    }
    std::fs::rename(&tmp, path).map_err(|e| e.to_string())
}

pub fn hex_sha256(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(digest.len() * 2);
    for b in digest {
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

pub fn short_sha(sha: &str) -> &str {
    sha.get(..8).unwrap_or(sha)
}

/// Verify that an OTA/audio download URL points to a trusted host (blocks SSRF via compromised commands).
pub fn validate_allowed_origin(url: &str, allowed_hosts: &[String]) -> Result<(), String> {
    let (host, _, _, _) = parse_http_url(url)?;
    if allowed_hosts.iter().any(|h| h == "*" || h.eq_ignore_ascii_case(&host)) {
        Ok(())
    } else {
        Err(format!("download host '{host}' is not in allowed origins"))
    }
}

/// Pure-Rust HTTP/1.1 GET downloader over `tokio::net::TcpStream` with strict size
/// and timeout caps. Avoids pulling TLS/C toolchains into static `armv7-musleabihf`;
/// authenticity and integrity are enforced via the SHA-256 from the MQTT command.
pub async fn download_http(
    url: &str,
    max_bytes: usize,
    timeout: Duration,
) -> Result<Vec<u8>, String> {
    let (host, port, host_header, path) = parse_http_url(url)?;

    tokio::time::timeout(timeout, async move {
        let mut stream = TcpStream::connect((host.as_str(), port))
            .await
            .map_err(|e| format!("HTTP connect to {host}:{port} failed: {e}"))?;

        let req = format!(
            "GET {path} HTTP/1.1\r\n\
             Host: {host_header}\r\n\
             User-Agent: gps-tag-box/0.1\r\n\
             Accept: application/wasm, */*\r\n\
             Connection: close\r\n\r\n"
        );
        stream
            .write_all(req.as_bytes())
            .await
            .map_err(|e| format!("HTTP write failed: {e}"))?;

        let mut raw = Vec::new();
        let mut chunk = [0u8; 8192];
        let limit = max_bytes + 16 * 1024;
        loop {
            let n = stream
                .read(&mut chunk)
                .await
                .map_err(|e| format!("HTTP read failed: {e}"))?;
            if n == 0 {
                break;
            }
            if raw.len() + n > limit {
                return Err(format!("HTTP response exceeded cap of {max_bytes} bytes"));
            }
            raw.extend_from_slice(&chunk[..n]);
        }

        parse_http_response(&raw, max_bytes)
    })
    .await
    .map_err(|_| format!("HTTP download timed out after {}s", timeout.as_secs()))?
}

fn parse_http_url(url: &str) -> Result<(String, u16, String, String), String> {
    if url.bytes().any(|b| b <= 0x20 || b == 0x7f) {
        return Err("OTA/audio URL contains illegal whitespace or control characters".to_string());
    }
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| format!("only plain http:// OTA URLs are supported (got '{url}')"))?;

    let (authority, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], rest[idx..].to_string()),
        None => (rest, "/".to_string()),
    };

    if authority.is_empty() || authority.contains('@') {
        return Err("invalid authority in OTA URL".to_string());
    }

    let (host, port) = if let Some(bracketed) = authority.strip_prefix('[') {
        let end = bracketed
            .find(']')
            .ok_or_else(|| "invalid IPv6 host in OTA URL".to_string())?;
        let host = bracketed[..end].to_string();
        let after = &bracketed[end + 1..];
        let port = match after.strip_prefix(':') {
            Some(p) => p.parse::<u16>().map_err(|_| "invalid port in OTA URL")?,
            None => 80,
        };
        (host, port)
    } else if let Some((h, p)) = authority.rsplit_once(':') {
        let port = p.parse::<u16>().map_err(|_| "invalid port in OTA URL")?;
        (h.to_string(), port)
    } else {
        (authority.to_string(), 80)
    };

    Ok((host, port, authority.to_string(), path))
}

fn parse_http_response(raw: &[u8], max_bytes: usize) -> Result<Vec<u8>, String> {
    let header_end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| "malformed HTTP response (missing header terminator)".to_string())?;

    let head = std::str::from_utf8(&raw[..header_end])
        .map_err(|_| "non-UTF-8 HTTP response headers".to_string())?;
    let mut lines = head.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| "empty HTTP response".to_string())?;
    let status_code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| format!("malformed HTTP status line: '{status_line}'"))?;
    if status_code != 200 {
        return Err(format!("HTTP server returned status {status_code}"));
    }

    let mut content_length: Option<usize> = None;
    let mut is_chunked = false;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            let name = name.trim().to_ascii_lowercase();
            let value = value.trim();
            if name == "content-length" {
                content_length = value.parse::<usize>().ok();
            } else if name == "transfer-encoding"
                && value.to_ascii_lowercase().contains("chunked")
            {
                is_chunked = true;
            }
        }
    }

    let body_raw = &raw[header_end + 4..];
    let body = if is_chunked {
        decode_chunked(body_raw, max_bytes)?
    } else {
        if let Some(expected) = content_length {
            if body_raw.len() < expected {
                return Err(format!(
                    "truncated HTTP body: expected {expected} bytes, got {}",
                    body_raw.len()
                ));
            }
            if expected > max_bytes {
                return Err(format!("HTTP body exceeds {max_bytes} bytes"));
            }
            body_raw[..expected].to_vec()
        } else {
            if body_raw.len() > max_bytes {
                return Err(format!("HTTP body exceeds {max_bytes} bytes"));
            }
            body_raw.to_vec()
        }
    };

    Ok(body)
}

fn decode_chunked(mut src: &[u8], max_bytes: usize) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    loop {
        let crlf = src
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or_else(|| "malformed chunked encoding (missing size CRLF)".to_string())?;
        let size_line = std::str::from_utf8(&src[..crlf])
            .map_err(|_| "invalid UTF-8 in chunk size".to_string())?;
        let size_hex = size_line.split(';').next().unwrap_or("").trim();
        let size = usize::from_str_radix(size_hex, 16)
            .map_err(|_| format!("invalid chunk size '{size_hex}'"))?;
        src = &src[crlf + 2..];
        if size == 0 {
            if src.len() < 2 {
                return Err("incomplete final HTTP chunk terminator".to_string());
            }
            break;
        }
        let next_len = out
            .len()
            .checked_add(size)
            .ok_or_else(|| "chunked body size overflow".to_string())?;
        if next_len > max_bytes {
            return Err(format!("chunked body exceeds {max_bytes} bytes"));
        }
        let needed = size
            .checked_add(2)
            .ok_or_else(|| "chunk size overflow".to_string())?;
        if src.len() < needed {
            return Err("truncated HTTP chunk".to_string());
        }
        if &src[size..size + 2] != b"\r\n" {
            return Err("malformed HTTP chunk (missing trailing CRLF)".to_string());
        }
        out.extend_from_slice(&src[..size]);
        src = &src[needed..];
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use box_proto::{BoxCommand, BoxCurseKind, BoxEvent, CurseJob, GuardKind};

    fn init_input(now_unix: i64) -> GuestInput {
        GuestInput::Init {
            now_unix,
            ribbon_pulled: false,
            stm32_link_up: true,
            mqtt_connected: true,
        }
    }

    #[test]
    fn runs_real_box_logic_wasm_in_wasmi() {
        let tmp_dir = std::env::temp_dir().join(format!(
            "gps-tag-box-wasm-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&tmp_dir);

        let mut host = WasmHost::open(&tmp_dir).expect("open embedded wasm");
        assert_eq!(host.sha256().len(), 64);

        let init = init_input(1000);
        let (init_acts, recovered) = host.handle(&init, &init);
        assert!(!recovered);
        assert!(init_acts
            .iter()
            .any(|a| matches!(a, HostAction::SetLed(_))));

        // Pull Pin 3 inside the real compiled WASM module
        let (pull_acts, _) = host.handle(
            &GuestInput::Pin3Changed {
                now_unix: 1005,
                pulled: true,
            },
            &init,
        );
        assert!(pull_acts.iter().any(|a| matches!(
            a,
            HostAction::SetGuard { check: GuardKind::Move, levels, .. } if !levels.is_empty()
        )));
        assert!(pull_acts.iter().any(|a| matches!(
            a,
            HostAction::EmitEvent {
                event: BoxEvent::RibbonLockChanged { pulled: true },
                ..
            }
        )));

        // Start an autonomous FragileBox curse via GuestInput::Command
        let (start_acts, _) = host.handle(
            &GuestInput::Command {
                now_unix: 1010,
                req_id: "req-1".into(),
                cmd: BoxCommand::StartCurse(CurseJob {
                    curse_id: 42,
                    kind: BoxCurseKind::FragileBox {
                        max_accel_mg: 1200,
                        max_gyro_dps: 0,
                    },
                    warmup_secs: 0,
                    duration_secs: 30,
                    expires_at_unix: 1040,
                }),
            },
            &init,
        );
        assert!(start_acts
            .iter()
            .any(|a| matches!(a, HostAction::SetActiveCurses(ids) if ids == &[42])));
        assert!(start_acts
            .iter()
            .any(|a| matches!(a, HostAction::SendAck(ack) if ack.ok && ack.req_id == "req-1")));

        // Verify SHA-256 mismatch is rejected without breaking active module
        assert!(host
            .stage_and_swap(EMBEDDED_WASM.to_vec(), "0000", &init)
            .is_err());

        // Verify valid OTA hot-swap persists and succeeds
        let expected_sha = host.sha256().to_string();
        let (new_sha, swap_acts) = host
            .stage_and_swap(EMBEDDED_WASM.to_vec(), &expected_sha, &init)
            .expect("valid hot-swap");
        assert_eq!(new_sha, expected_sha);
        assert!(!swap_acts.is_empty());
        assert!(tmp_dir.join("logic.wasm").exists());

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[test]
    fn parses_chunked_and_content_length_http() {
        let plain = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello";
        assert_eq!(parse_http_response(plain, 64).unwrap(), b"hello");

        let chunked = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n";
        assert_eq!(parse_http_response(chunked, 64).unwrap(), b"hello world");

        // Malformed chunk lengths / overflow / missing CRLF must return Err (never panic)
        let overflow = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nffffffff\r\nabc\r\n0\r\n\r\n";
        assert!(parse_http_response(overflow, 64).is_err());

        let bad_crlf = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhelloXX0\r\n\r\n";
        assert!(parse_http_response(bad_crlf, 64).is_err());

        // Control chars / CRLF injection and untrusted origins rejected
        assert!(parse_http_url("http://10.42.0.1:3000/a\r\nX-Bad: 1").is_err());
        let allowed = vec!["10.42.0.1".to_string()];
        assert!(validate_allowed_origin("http://10.42.0.1:3000/api/box/logic.wasm", &allowed).is_ok());
        assert!(validate_allowed_origin("http://evil.example/logic.wasm", &allowed).is_err());
    }
}
