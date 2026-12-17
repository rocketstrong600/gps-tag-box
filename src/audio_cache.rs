//! Content-addressed WAV sound-pack cache under `/data/gps-tag-box/audio/<sha256>.wav`.
//!
//! Piezo RTTTL tunes live inside `box_logic.wasm`, while larger VoLTE voice-call
//! `.wav` clips are fetched from `gps-tag-server`, verified by SHA-256, and cached
//! on NAND so repeated calls dial immediately with zero download latency.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use crate::wasm_host::{download_http, hex_sha256, short_sha};

/// Maximum single WAV clip size accepted from server (4 MiB ≈ 2+ minutes at 16 kHz mono PCM).
pub const MAX_AUDIO_CLIP_BYTES: usize = 4 * 1024 * 1024;
/// Maximum total disk budget for cached WAV clips on NAND (16 MiB).
const MAX_CACHE_BYTES: u64 = 16 * 1024 * 1024;
const AUDIO_DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(30);

static TMP_SEQ: AtomicU64 = AtomicU64::new(1);

/// Validate that `sha` is a 64-character hex SHA-256 digest and normalize to lowercase.
fn normalize_sha256(sha: &str) -> Result<String, String> {
    let clean = sha.trim().to_ascii_lowercase();
    if clean.len() != 64 || !clean.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!("invalid audio SHA-256 '{sha}'"));
    }
    Ok(clean)
}

/// Return the local filesystem path for a verified WAV clip, downloading and caching
/// it if not already present on disk. `pinned` (if set) is protected from LRU eviction.
pub async fn ensure_clip(
    data_dir: impl AsRef<Path>,
    clip_url: &str,
    expected_sha256: &str,
    pinned: Option<&Path>,
) -> Result<PathBuf, String> {
    let sha = normalize_sha256(expected_sha256)?;
    let audio_dir = data_dir.as_ref().join("audio");
    let target = audio_dir.join(format!("{sha}.wav"));

    if let Ok(meta) = std::fs::metadata(&target) {
        if meta.len() <= MAX_AUDIO_CLIP_BYTES as u64 {
            if let Ok(existing) = std::fs::read(&target) {
                if hex_sha256(&existing) == sha {
                    touch_mtime(&target);
                    tracing::debug!("audio cache hit: {}", target.display());
                    return Ok(target);
                }
            }
        }
        tracing::warn!("corrupt/oversized cached audio {}; re-downloading", target.display());
    }

    tracing::info!(
        "downloading audio clip {} (sha256 {})",
        clip_url,
        short_sha(&sha)
    );
    let bytes = download_http(clip_url, MAX_AUDIO_CLIP_BYTES, AUDIO_DOWNLOAD_TIMEOUT).await?;
    store_verified(&audio_dir, &sha, &bytes, MAX_CACHE_BYTES, pinned)
}

fn touch_mtime(path: &Path) {
    if let Ok(file) = std::fs::OpenOptions::new().write(true).open(path) {
        let _ = file.set_modified(SystemTime::now());
    }
}

fn store_verified(
    audio_dir: &Path,
    expected_sha: &str,
    bytes: &[u8],
    cache_cap_bytes: u64,
    pinned: Option<&Path>,
) -> Result<PathBuf, String> {
    let actual = hex_sha256(bytes);
    if actual != expected_sha {
        return Err(format!(
            "audio SHA-256 mismatch: expected {}, got {}",
            short_sha(expected_sha),
            short_sha(&actual)
        ));
    }

    std::fs::create_dir_all(audio_dir).map_err(|e| format!("create audio dir: {e}"))?;
    let target = audio_dir.join(format!("{expected_sha}.wav"));
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp = audio_dir.join(format!("{expected_sha}.{}.{seq}.wav.tmp", std::process::id()));
    std::fs::write(&tmp, bytes).map_err(|e| format!("write temp audio: {e}"))?;
    if let Err(e) = std::fs::rename(&tmp, &target) {
        let _ = std::fs::remove_file(&tmp);
        return Err(format!("commit cached audio: {e}"));
    }

    prune_cache(audio_dir, &target, pinned, cache_cap_bytes);
    Ok(target)
}

fn prune_cache(audio_dir: &Path, keep: &Path, pinned: Option<&Path>, cap_bytes: u64) {
    let Ok(entries) = std::fs::read_dir(audio_dir) else {
        return;
    };
    let mut files: Vec<(PathBuf, u64, SystemTime)> = Vec::new();
    let mut total: u64 = 0;

    for entry in entries.flatten() {
        let path = entry.path();
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        // Clean up orphaned `.wav.tmp` files older than 5 minutes so NAND never leaks (R8).
        if name.ends_with(".wav.tmp") {
            if let Ok(meta) = entry.metadata() {
                if let Ok(modified) = meta.modified() {
                    if let Ok(age) = modified.elapsed() {
                        if age.as_secs() > 300 {
                            let _ = std::fs::remove_file(&path);
                        }
                    }
                }
            }
            continue;
        }
        if path.extension().and_then(|e| e.to_str()) != Some("wav") {
            continue;
        }
        if let Ok(meta) = entry.metadata() {
            let len = meta.len();
            let mtime = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
            total += len;
            files.push((path, len, mtime));
        }
    }

    if total <= cap_bytes {
        return;
    }

    // Evict least-recently-used clips first until under cap, never removing `keep` or `pinned`.
    files.sort_by_key(|(_, _, mtime)| *mtime);
    for (path, len, _) in files {
        if total <= cap_bytes {
            break;
        }
        if path == keep || pinned.is_some_and(|p| p == path) {
            continue;
        }
        if std::fs::remove_file(&path).is_ok() {
            total = total.saturating_sub(len);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stores_verifies_and_prunes_audio_cache() {
        let dir = std::env::temp_dir().join(format!(
            "gps-tag-box-audio-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);

        let clip1 = vec![1u8; 600];
        let sha1 = hex_sha256(&clip1);
        let p1 = store_verified(&dir, &sha1, &clip1, 1000, None).expect("store clip1");
        assert!(p1.exists());

        // Reject mismatched hash
        assert!(store_verified(&dir, &sha1, &[2u8; 600], 1000, None).is_err());

        // Pinning clip1 protects it from eviction when clip2 arrives
        let clip2 = vec![3u8; 600];
        let sha2 = hex_sha256(&clip2);
        let p2 = store_verified(&dir, &sha2, &clip2, 1000, Some(&p1)).expect("store clip2");
        assert!(p1.exists());
        assert!(p2.exists());

        // Unpinned store prunes oldest clip
        let clip3 = vec![4u8; 600];
        let sha3 = hex_sha256(&clip3);
        let p3 = store_verified(&dir, &sha3, &clip3, 1000, None).expect("store clip3");
        assert!(p3.exists());
        assert!(!p1.exists() || !p2.exists());

        let _ = std::fs::remove_dir_all(&dir);
    }
}
