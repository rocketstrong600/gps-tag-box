//! Main box runtime: bridges `ec21d` + `ec21-boardd` + `wasmi` guest + `EventOutbox` + MQTT.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use box_proto::wasm_abi::{GuestInput, HostAction};
use box_proto::{
    BoxCommand, BoxEvent, BoxGnssFix, BoxLedMode, BoxOnlineStatus, BoxTelemetry, CommandAck,
    CommandEnvelope, CurseJob, GuardKind, PROTOCOL_VERSION,
};
use ec21_client::proto::{self, BoardEvent, Event, LedParams, NdefRecord, Topic};
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::mpsc;

use crate::audio_cache;
use crate::daemons::Daemons;
use crate::hang_guard::HangGuard;
use crate::mqtt::{MqttHandle, MqttSignal};
use crate::outbox::EventOutbox;
use crate::wasm_host::{self, WasmHost, MAX_OTA_WASM_BYTES};

const HANG_LIMIT: Duration = Duration::from_secs(60);
const OTA_DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(20);
const OUTBOX_RETRY_INTERVAL: Duration = Duration::from_secs(5);

pub struct Config {
    pub box_id: String,
    pub mqtt_host: String,
    pub mqtt_port: u16,
    pub mqtt_user: Option<String>,
    pub mqtt_pass: Option<String>,
    pub data_dir: String,
    pub gnss_interval_ms: u32,
    pub telemetry_interval_s: u64,
    pub watchdog_s: u16,
    /// Trusted hosts allowed for HTTP OTA WASM and WAV sound-pack downloads.
    pub allowed_download_hosts: Vec<String>,
}

impl Config {
    pub fn from_env() -> Self {
        let var = |k: &str| std::env::var(k).ok().filter(|v| !v.trim().is_empty());
        let mqtt_host = var("MQTT_HOST").unwrap_or_else(|| "10.42.0.1".into());
        let allowed_download_hosts = match var("OTA_ALLOWED_HOSTS") {
            Some(list) => list
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect(),
            None => vec![
                mqtt_host.clone(),
                "10.42.0.1".into(),
                "127.0.0.1".into(),
                "localhost".into(),
            ],
        };
        Self {
            box_id: var("BOX_ID").unwrap_or_else(|| "box-1".into()),
            mqtt_host,
            mqtt_port: var("MQTT_PORT").and_then(|v| v.parse().ok()).unwrap_or(1883),
            mqtt_user: var("MQTT_USER").or_else(|| Some("box".into())),
            mqtt_pass: var("MQTT_PASS").or_else(|| Some("BoxPassword".into())),
            data_dir: var("BOX_DATA_DIR").unwrap_or_else(|| "/data/gps-tag-box".into()),
            gnss_interval_ms: var("BOX_GNSS_MS")
                .and_then(|v| v.parse().ok())
                .unwrap_or(5000),
            telemetry_interval_s: var("BOX_TELEMETRY_S")
                .and_then(|v| v.parse().ok())
                .unwrap_or(5),
            watchdog_s: var("BOX_WATCHDOG_S")
                .and_then(|v| v.parse().ok())
                .unwrap_or(180),
            allowed_download_hosts,
        }
    }
}

#[derive(Default)]
struct BoxRuntimeState {
    firmware: Option<String>,
    imei: Option<String>,
    power_on: Option<String>,
    stm32_link_up: bool,
    stm32_uptime_s: Option<u32>,
    rsrp_dbm: Option<i16>,
    operator: Option<String>,
    fix: Option<BoxGnssFix>,
    ribbon_pulled: bool,
    active_curse_ids: Vec<i64>,
    /// Host-mirrored authoritative curses & ribbon config replayed on OTA swap / guest recovery (R5).
    curse_jobs: Vec<CurseJob>,
    ribbon_cfg: Option<(bool, u16, u16)>,
    /// Currently in-flight outbox event waiting for server `AckEvent` receipt (C5).
    in_flight_event: Option<(String, Instant)>,
    /// Currently playing call audio clip protected from LRU cache eviction (B4).
    pinned_audio: Option<PathBuf>,
}

struct Runner {
    d: Daemons,
    mqtt: MqttHandle,
    cfg: Arc<Config>,
    st: Arc<Mutex<BoxRuntimeState>>,
    outbox: Arc<Mutex<EventOutbox>>,
    wasm: Arc<Mutex<WasmHost>>,
    /// Serializes NFC writes, VoLTE calls, audio cache updates, and OTA updates (R4, R8).
    nfc_lock: Arc<tokio::sync::Mutex<()>>,
    call_lock: Arc<tokio::sync::Mutex<()>>,
    audio_lock: Arc<tokio::sync::Mutex<()>>,
    ota_lock: Arc<tokio::sync::Mutex<()>>,
}

enum Exit {
    Stop,
    Reconnect,
}

pub async fn run(cfg: Config) -> crate::Result<()> {
    let guard = HangGuard::start(HANG_LIMIT);
    let mut term = signal(SignalKind::terminate())?;
    let mut int = signal(SignalKind::interrupt())?;

    let cfg = Arc::new(cfg);
    let st = Arc::new(Mutex::new(BoxRuntimeState::default()));
    let outbox = Arc::new(Mutex::new(EventOutbox::open(&cfg.data_dir)));
    let wasm = Arc::new(Mutex::new(
        WasmHost::open(&cfg.data_dir).map_err(|e| format!("failed to initialize wasmi: {e}"))?,
    ));

    tracing::info!(
        "starting gps-tag-box '{}' -> mqtt://{}:{} (wasm {})",
        cfg.box_id,
        cfg.mqtt_host,
        cfg.mqtt_port,
        wasm_host::short_sha(wasm.lock().unwrap().sha256()),
    );

    let (mqtt, mut mqtt_rx) = MqttHandle::start(
        cfg.box_id.clone(),
        cfg.mqtt_host.clone(),
        cfg.mqtt_port,
        cfg.mqtt_user.clone(),
        cfg.mqtt_pass.clone(),
    );

    let nfc_lock = Arc::new(tokio::sync::Mutex::new(()));
    let call_lock = Arc::new(tokio::sync::Mutex::new(()));
    let audio_lock = Arc::new(tokio::sync::Mutex::new(()));
    let ota_lock = Arc::new(tokio::sync::Mutex::new(()));

    loop {
        let d = tokio::select! {
            d = Daemons::connect(|| guard.check_in()) => d,
            _ = term.recv() => return Ok(()),
            _ = int.recv() => return Ok(()),
        };

        let runner = Arc::new(Runner {
            d,
            mqtt: mqtt.clone(),
            cfg: cfg.clone(),
            st: st.clone(),
            outbox: outbox.clone(),
            wasm: wasm.clone(),
            nfc_lock: nfc_lock.clone(),
            call_lock: call_lock.clone(),
            audio_lock: audio_lock.clone(),
            ota_lock: ota_lock.clone(),
        });

        match runner
            .clone()
            .session(&guard, &mut term, &mut int, &mut mqtt_rx)
            .await
        {
            Ok(Exit::Stop) => {
                runner.shutdown().await;
                return Ok(());
            }
            Ok(Exit::Reconnect) => tracing::warn!("daemon socket closed; reconnecting"),
            Err(e) => tracing::warn!("session error: {e}; reconnecting"),
        }
        guard.check_in();
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

impl Runner {
    async fn session(
        self: Arc<Self>,
        guard: &HangGuard,
        term: &mut tokio::signal::unix::Signal,
        int: &mut tokio::signal::unix::Signal,
        mqtt_rx: &mut mpsc::Receiver<MqttSignal>,
    ) -> crate::Result<Exit> {
        let mut modem_events = self.d.modem.subscribe(Topic::MODEM).await?;
        let mut board_events = self.d.board.subscribe(Topic::BOARD).await?;

        self.setup(guard).await;
        guard.check_in();

        if self.mqtt.is_connected() {
            self.publish_online_status().await;
            self.try_send_outbox_head(false).await;
        }

        let mut tick_1hz = tokio::time::interval(Duration::from_secs(1));
        let mut telem_tick =
            tokio::time::interval(Duration::from_secs(self.cfg.telemetry_interval_s.max(1)));

        loop {
            tokio::select! {
                _ = tick_1hz.tick() => {
                    guard.check_in();
                    self.dispatch_guest(GuestInput::Tick { now_unix: unix_now() }).await;
                }
                _ = telem_tick.tick() => {
                    if self.mqtt.is_connected() {
                        self.publish_telemetry().await;
                        self.try_send_outbox_head(false).await;
                    }
                }
                _ = term.recv() => return Ok(Exit::Stop),
                _ = int.recv() => return Ok(Exit::Stop),
                sig = mqtt_rx.recv() => match sig {
                    Some(MqttSignal::Connected) => {
                        self.st.lock().unwrap().in_flight_event = None;
                        self.dispatch_guest(self.link_state_input()).await;
                        self.publish_online_status().await;
                        self.publish_telemetry().await;
                        self.try_send_outbox_head(true).await;
                    }
                    Some(MqttSignal::Disconnected) => {
                        self.st.lock().unwrap().in_flight_event = None;
                        self.dispatch_guest(self.link_state_input()).await;
                    }
                    Some(MqttSignal::Command(env)) => {
                        tokio::spawn(self.clone().handle_command(env));
                    }
                    None => return Ok(Exit::Stop),
                },
                ev = modem_events.recv() => match ev {
                    Ok(ev) => self.clone().on_daemon_event(ev).await,
                    Err(RecvError::Lagged(n)) => {
                        tracing::warn!("missed {n} modem events; resampling Pin 3 GPIO");
                        self.resample_pin3().await;
                    }
                    Err(RecvError::Closed) => return Ok(Exit::Reconnect),
                },
                ev = board_events.recv() => match ev {
                    Ok(ev) => self.clone().on_daemon_event(ev).await,
                    Err(RecvError::Lagged(n)) => tracing::warn!("missed {n} board events"),
                    Err(RecvError::Closed) => return Ok(Exit::Reconnect),
                },
            }
        }
    }

    fn init_input(&self) -> GuestInput {
        let st = self.st.lock().unwrap();
        GuestInput::Init {
            now_unix: unix_now(),
            ribbon_pulled: st.ribbon_pulled,
            stm32_link_up: st.stm32_link_up,
            mqtt_connected: self.mqtt.is_connected(),
        }
    }

    fn link_state_input(&self) -> GuestInput {
        let stm32_link_up = self.st.lock().unwrap().stm32_link_up;
        GuestInput::LinkState {
            now_unix: unix_now(),
            stm32_link_up,
            mqtt_connected: self.mqtt.is_connected(),
        }
    }

    async fn dispatch_guest(&self, input: GuestInput) {
        let recovery = self.init_input();
        let (actions, recovered) = {
            let mut host = self.wasm.lock().unwrap();
            host.handle(&input, &recovery)
        };
        // On trap recovery, suppress `SetActiveCurses([])` from fresh Init so the host's
        // authoritative `curse_jobs` mirror isn't wiped right before replay (C1)!
        self.execute_actions_inner(actions, recovered).await;
        if recovered {
            self.replay_host_enforcement_state().await;
        }
    }

    async fn resample_pin3(&self) {
        let pin = proto::GpioWatchParams::new(proto::PIN3_GPIO)
            .bias(proto::GpioBias::PullUp)
            .debounce_ms(50);
        if let Ok(g) = self.d.modem.call::<proto::GpioWatch>(pin).await {
            let pulled = !g.high;
            let prev = {
                let mut st = self.st.lock().unwrap();
                let prev = st.ribbon_pulled;
                st.ribbon_pulled = pulled;
                prev
            };
            if prev != pulled {
                tracing::info!("Pin 3 resampled after lag: pulled={pulled}");
                self.dispatch_guest(GuestInput::Pin3Changed {
                    now_unix: unix_now(),
                    pulled,
                })
                .await;
            }
        }
    }

    /// Replays host-mirrored ribbon lock config & non-expired curses into a freshly
    /// instantiated WASM guest after OTA hot-swap or trap recovery (R5).
    async fn replay_host_enforcement_state(&self) {
        let now = unix_now();
        let (ribbon_cfg, active_jobs) = {
            let mut st = self.st.lock().unwrap();
            st.curse_jobs.retain(|j| j.expires_at_unix > now);
            (st.ribbon_cfg, st.curse_jobs.clone())
        };

        let recovery = self.init_input();
        if let Some((enabled, accel_mg, gyro_dps)) = ribbon_cfg {
            let cmd = GuestInput::Command {
                now_unix: now,
                req_id: String::new(),
                cmd: BoxCommand::SetRibbonLock {
                    enabled,
                    accel_mg,
                    gyro_dps,
                },
            };
            let (acts, _) = self.wasm.lock().unwrap().handle(&cmd, &recovery);
            let acts = acts
                .into_iter()
                .filter(|a| !matches!(a, HostAction::SendAck(_)))
                .collect();
            self.execute_actions(acts).await;
        }
        if !active_jobs.is_empty() {
            let cmd = GuestInput::Command {
                now_unix: now,
                req_id: String::new(),
                cmd: BoxCommand::SyncCurses {
                    active: active_jobs,
                },
            };
            let (acts, _) = self.wasm.lock().unwrap().handle(&cmd, &recovery);
            let acts = acts
                .into_iter()
                .filter(|a| !matches!(a, HostAction::SendAck(_)))
                .collect();
            self.execute_actions(acts).await;
        }
    }

    async fn execute_actions(&self, actions: Vec<HostAction>) {
        self.execute_actions_inner(actions, false).await;
    }

    async fn execute_actions_inner(&self, actions: Vec<HostAction>, preserve_curse_mirror: bool) {
        // Track whether any hardware RPC in this batch failed so an accompanying SendAck
        // reports real hardware failure instead of a false-positive ok=true (C4).
        let mut hw_err: Option<String> = None;

        for action in actions {
            match action {
                HostAction::SetGuard {
                    check,
                    levels,
                    debounce_ms,
                    window_ms,
                    holdoff_ms,
                } => {
                    let p = proto::GuardParams {
                        check: match check {
                            GuardKind::Move => proto::GuardCheck::Move,
                            GuardKind::Shock => proto::GuardCheck::Shock,
                        },
                        levels: levels
                            .into_iter()
                            .map(|l| proto::GuardLevel::new(l.accel_mg, l.gyro_dps))
                            .collect(),
                        debounce_ms,
                        window_ms,
                        holdoff_ms,
                    };
                    // Retry once on transient board RPC failure so enforcement isn't silently stale (R2).
                    let mut res = self.d.board.call::<proto::BoardGuard>(p.clone()).await;
                    if res.is_err() {
                        tokio::time::sleep(Duration::from_millis(150)).await;
                        res = self.d.board.call::<proto::BoardGuard>(p).await;
                    }
                    if let Err(e) = res {
                        tracing::warn!("board.guard failed after retry: {e}");
                        hw_err.get_or_insert_with(|| format!("board.guard: {e}"));
                    }
                }
                HostAction::SetLed(mode) => {
                    let p = match mode {
                        BoxLedMode::Off => LedParams::Off,
                        BoxLedMode::On => LedParams::On,
                        BoxLedMode::Blink { on_ms, off_ms } => LedParams::Blink { on_ms, off_ms },
                    };
                    if let Err(e) = self.d.board.call::<proto::BoardLed>(p).await {
                        tracing::warn!("board.led: {e}");
                        hw_err.get_or_insert_with(|| format!("board.led: {e}"));
                    }
                }
                HostAction::PlaySound { name, repeat } => {
                    let p = proto::SoundParams::new(name).repeat(repeat);
                    warn_err("board.sound", self.d.board.call::<proto::BoardSound>(p).await);
                }
                HostAction::PlayRtttl { tune, repeat } => {
                    let p = proto::RtttlParams::new(tune).repeat(repeat);
                    warn_err("board.rtttl", self.d.board.call::<proto::BoardRtttl>(p).await);
                }
                HostAction::BuzzerStop => {
                    warn_err(
                        "board.buzzer_stop",
                        self.d.board.call::<proto::BoardBuzzerStop>(()).await,
                    );
                }
                HostAction::SetVolume { percent } => {
                    warn_err(
                        "board.volume",
                        self.d
                            .board
                            .call::<proto::BoardVolume>(proto::VolumeParams { percent })
                            .await,
                    );
                }
                HostAction::SetClaimNfc { uri, code } => {
                    if let Err(e) = self.write_claim_nfc_verified(&uri, &code).await {
                        tracing::warn!("board.nfc.write: {e}");
                        hw_err.get_or_insert(e);
                    }
                }
                HostAction::SetGnss {
                    enabled,
                    interval_ms,
                } => {
                    let res = if enabled {
                        self.d
                            .modem
                            .call::<proto::GnssStart>(proto::GnssStartParams { interval_ms })
                            .await
                            .map(drop)
                    } else {
                        self.d.modem.call::<proto::GnssStop>(()).await.map(drop)
                    };
                    if let Err(e) = res {
                        tracing::warn!("gnss: {e}");
                        hw_err.get_or_insert_with(|| format!("gnss: {e}"));
                    }
                }
                HostAction::EmitEvent {
                    occurred_at_unix,
                    event,
                } => {
                    self.record_and_send_event_at(event, occurred_at_unix).await;
                }
                HostAction::SendAck(mut ack) => {
                    if ack.ok {
                        if let Some(ref err) = hw_err {
                            ack.ok = false;
                            ack.message = Some(err.clone());
                        }
                    }
                    warn_err("mqtt.ack", self.mqtt.publish_ack(&ack).await);
                }
                HostAction::SetActiveCurses(ids) => {
                    if !preserve_curse_mirror {
                        let mut st = self.st.lock().unwrap();
                        st.active_curse_ids = ids.clone();
                        st.curse_jobs.retain(|j| ids.contains(&j.curse_id));
                    }
                }
                HostAction::Log(msg) => {
                    tracing::info!("[wasm] {msg}");
                }
            }
        }
    }

    /// Serialized NFC write with pre-read skip (EEPROM wear protection), bounded retry (R1),
    /// and post-write readback verification (C4, R4).
    async fn write_claim_nfc_verified(&self, uri: &str, code: &str) -> Result<bool, String> {
        let _guard = self.nfc_lock.lock().await;
        let want = vec![NdefRecord::uri(uri), NdefRecord::text(code)];
        let unchanged = self
            .d
            .board
            .call::<proto::BoardNfcReadNdef>(())
            .await
            .is_ok_and(|have| have == want);
        if unchanged {
            return Ok(false);
        }

        let mut last_err = String::new();
        for attempt in 1..=3u8 {
            if attempt > 1 {
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            if let Err(e) = self
                .d
                .board
                .call::<proto::BoardNfcWriteNdef>(proto::NdefParams {
                    records: want.clone(),
                })
                .await
            {
                last_err = format!("nfc write attempt {attempt} failed: {e}");
                tracing::warn!("{last_err}");
                continue;
            }

            match self.d.board.call::<proto::BoardNfcReadNdef>(()).await {
                Ok(readback) if readback == want => return Ok(true),
                Ok(_) => {
                    last_err = format!("nfc readback mismatch after write (attempt {attempt})");
                    tracing::warn!("{last_err}");
                }
                Err(e) => {
                    last_err = format!("nfc readback verify attempt {attempt} failed: {e}");
                    tracing::warn!("{last_err}");
                }
            }
        }
        Err(last_err)
    }

    async fn setup(&self, guard: &HangGuard) {
        if let Ok(info) = self.d.modem.call::<proto::Info>(()).await {
            let mut st = self.st.lock().unwrap();
            st.firmware = info.firmware;
            st.imei = info.imei;
        }
        guard.check_in();

        warn_err(
            "data.connect",
            self.d
                .modem
                .call::<proto::DataConnect>(proto::DataConnectParams::default())
                .await,
        );
        guard.check_in();

        let gnss = proto::GnssStartParams {
            interval_ms: Some(self.cfg.gnss_interval_ms),
        };
        warn_err("gnss.start", self.d.modem.call::<proto::GnssStart>(gnss).await);
        guard.check_in();

        if let Ok(s) = self.d.modem.call::<proto::GetStatus>(()).await {
            let mut st = self.st.lock().unwrap();
            st.operator = s.registration.and_then(|r| r.operator);
            st.rsrp_dbm = s.signal.and_then(|sig| sig.rsrp);
        }

        if let Ok(g) = self.d.modem.call::<proto::GnssGetStatus>(()).await {
            if let Some(f) = g.fix.filter(|f| f.final_fix) {
                self.st.lock().unwrap().fix = Some(map_fix(&f));
            }
        }
        guard.check_in();

        // Watch Pin 3 (GPIO 42): pull-up to 1.8V; switch closes to GND when pulled -> LOW = pulled, HIGH = in.
        let pin = proto::GpioWatchParams::new(proto::PIN3_GPIO)
            .bias(proto::GpioBias::PullUp)
            .debounce_ms(50);
        match self.d.modem.call::<proto::GpioWatch>(pin).await {
            Ok(g) => {
                let pulled = !g.high;
                self.st.lock().unwrap().ribbon_pulled = pulled;
                tracing::info!(
                    "Pin 3 (GPIO {}): {}",
                    g.line,
                    if pulled { "pulled" } else { "in" }
                );
            }
            Err(e) => tracing::warn!("gpio.watch: {e}"),
        }
        guard.check_in();

        if let Ok(b) = self.d.board.call::<proto::BoardStatusCall>(()).await {
            {
                let mut st = self.st.lock().unwrap();
                st.stm32_link_up = b.link_up;
                st.stm32_uptime_s = b.stm32_uptime_s;
                st.power_on = b.power_on.map(|p| format!("{p:?}").to_lowercase());
            }
            if b.link_up {
                self.setup_board_watchdog().await;
            }
        }
        guard.check_in();

        self.dispatch_guest(self.init_input()).await;
    }

    async fn setup_board_watchdog(&self) {
        if self.cfg.watchdog_s > 0 {
            let wd = proto::WatchdogParams {
                timeout_s: self.cfg.watchdog_s,
            };
            warn_err(
                "board.watchdog",
                self.d.board.call::<proto::BoardWatchdog>(wd).await,
            );
        }
    }

    async fn shutdown(&self) {
        tracing::info!("shutting down gps-tag-box");
        let _ = self
            .mqtt
            .publish_status(&BoxOnlineStatus::Offline {
                reason: Some("shutdown".into()),
            })
            .await;
        warn_err(
            "board.watchdog",
            self.d
                .board
                .call::<proto::BoardWatchdog>(proto::WatchdogParams { timeout_s: 0 })
                .await,
        );
        warn_err("gnss.stop", self.d.modem.call::<proto::GnssStop>(()).await);
        warn_err(
            "gpio.unwatch",
            self.d
                .modem
                .call::<proto::GpioUnwatch>(proto::GpioUnwatchParams {
                    line: proto::PIN3_GPIO,
                })
                .await,
        );
        warn_err(
            "board.guard(move)",
            self.d
                .board
                .call::<proto::BoardGuard>(proto::GuardParams::disarm(proto::GuardCheck::Move))
                .await,
        );
        warn_err(
            "board.guard(shock)",
            self.d
                .board
                .call::<proto::BoardGuard>(proto::GuardParams::disarm(proto::GuardCheck::Shock))
                .await,
        );
        warn_err(
            "board.led",
            self.d.board.call::<proto::BoardLed>(LedParams::Off).await,
        );
    }

    async fn on_daemon_event(self: Arc<Self>, ev: Event) {
        match ev {
            Event::Registration(r) => {
                self.st.lock().unwrap().operator = r.operator;
            }
            Event::GnssFix(f) if f.final_fix => {
                let fix = map_fix(&f);
                self.st.lock().unwrap().fix = Some(fix.clone());
                self.dispatch_guest(GuestInput::GnssFix {
                    now_unix: unix_now(),
                    fix,
                })
                .await;
            }
            Event::Gpio(g) if g.line == proto::PIN3_GPIO => {
                let pulled = !g.high;
                self.st.lock().unwrap().ribbon_pulled = pulled;
                tracing::info!("Pin 3 changed: pulled={pulled}");
                self.dispatch_guest(GuestInput::Pin3Changed {
                    now_unix: unix_now(),
                    pulled,
                })
                .await;
            }
            Event::SmsReceived(m) => {
                let text = m.text.clone();
                let from = m.from.clone();
                let _ = self
                    .d
                    .modem
                    .call::<proto::SmsDelete>(proto::SmsDeleteParams { id: m.id })
                    .await;
                self.record_and_send_event_at(BoxEvent::SmsReceived { from, text }, unix_now())
                    .await;
            }
            Event::Board(BoardEvent::LinkUp) => {
                self.st.lock().unwrap().stm32_link_up = true;
                self.setup_board_watchdog().await;
                self.dispatch_guest(self.link_state_input()).await;
                if self.mqtt.is_connected() {
                    self.publish_online_status().await;
                }
            }
            Event::Board(BoardEvent::LinkDown) => {
                self.st.lock().unwrap().stm32_link_up = false;
                self.dispatch_guest(self.link_state_input()).await;
                if self.mqtt.is_connected() {
                    self.publish_online_status().await;
                }
            }
            Event::Board(BoardEvent::Moved(peak)) => {
                self.dispatch_guest(GuestInput::ImuMoved {
                    now_unix: unix_now(),
                    level: peak.level,
                    accel_mg: peak.accel_mg,
                    gyro_dps: peak.gyro_dps,
                })
                .await;
            }
            Event::Board(BoardEvent::Shock(peak)) => {
                self.dispatch_guest(GuestInput::ImuShock {
                    now_unix: unix_now(),
                    level: peak.level,
                    accel_mg: peak.accel_mg,
                    gyro_dps: peak.gyro_dps,
                })
                .await;
            }
            Event::Board(BoardEvent::NfcWritten) => {
                let runner = self.clone();
                tokio::spawn(async move {
                    // Emit generic summary (without dumping raw NDEF URI) so secret claim codes stay private.
                    if let Ok(records) = runner.d.board.call::<proto::BoardNfcReadNdef>(()).await {
                        let summary = format!("{} NDEF record(s)", records.len());
                        runner
                            .dispatch_guest(GuestInput::NfcWritten {
                                now_unix: unix_now(),
                                summary,
                            })
                            .await;
                    }
                });
            }
            _ => {}
        }
    }

    async fn record_and_send_event_at(&self, event: BoxEvent, occurred_at_unix: i64) {
        let _ = self.outbox.lock().unwrap().push(event, occurred_at_unix);
        if self.mqtt.is_connected() {
            self.try_send_outbox_head(false).await;
        }
    }

    /// Publish the head of the persistent outbox without removing it; the event is only
    /// popped when the server returns `BoxCommand::AckEvent { event_id }` after DB commit (C5).
    async fn try_send_outbox_head(&self, force: bool) {
        let head = self.outbox.lock().unwrap().front().cloned();
        let Some(env) = head else {
            self.st.lock().unwrap().in_flight_event = None;
            return;
        };

        let now = Instant::now();
        {
            let st = self.st.lock().unwrap();
            if !force {
                if let Some((ref id, sent_at)) = st.in_flight_event {
                    if id == &env.event_id && now.duration_since(sent_at) < OUTBOX_RETRY_INTERVAL {
                        return;
                    }
                }
            }
        }

        match self.mqtt.publish_event(&env).await {
            Ok(()) => {
                self.st.lock().unwrap().in_flight_event = Some((env.event_id, now));
            }
            Err(e) => {
                tracing::debug!("outbox publish deferred: {e}");
            }
        }
    }

    async fn publish_online_status(&self) {
        let wasm_sha256 = Some(self.wasm.lock().unwrap().sha256().to_string());
        let status = {
            let st = self.st.lock().unwrap();
            BoxOnlineStatus::Online {
                protocol_version: PROTOCOL_VERSION,
                firmware: st.firmware.clone(),
                imei: st.imei.clone(),
                power_on: st.power_on.clone(),
                stm32_link_up: st.stm32_link_up,
                wasm_sha256,
            }
        };
        warn_err("mqtt.status", self.mqtt.publish_status(&status).await);
    }

    async fn publish_telemetry(&self) {
        if let Ok(b) = self.d.board.call::<proto::BoardStatusCall>(()).await {
            let mut st = self.st.lock().unwrap();
            st.stm32_link_up = b.link_up;
            st.stm32_uptime_s = b.stm32_uptime_s;
        }
        let telemetry = {
            let st = self.st.lock().unwrap();
            BoxTelemetry {
                ts_unix: unix_now(),
                fix: st.fix.clone(),
                rsrp_dbm: st.rsrp_dbm,
                operator: st.operator.clone(),
                stm32_link_up: st.stm32_link_up,
                stm32_uptime_s: st.stm32_uptime_s,
                ribbon_pulled: st.ribbon_pulled,
                active_curse_ids: st.active_curse_ids.clone(),
            }
        };
        warn_err(
            "mqtt.telemetry",
            self.mqtt.publish_telemetry(&telemetry).await,
        );
    }

    async fn handle_command(self: Arc<Self>, env: CommandEnvelope) {
        // Redact sensitive payloads (SMS bodies, phone numbers, rolling NFC claim URI/code) (C4).
        tracing::info!(
            "MQTT command {}: {}",
            env.req_id,
            redact_command_summary(&env.cmd)
        );

        match env.cmd {
            // Application-level outbox receipt from server (C5) — no ACK needed.
            BoxCommand::AckEvent { event_id } => {
                let removed = self.outbox.lock().unwrap().ack_event(&event_id);
                {
                    let mut st = self.st.lock().unwrap();
                    if st
                        .in_flight_event
                        .as_ref()
                        .is_some_and(|(id, _)| id == &event_id)
                    {
                        st.in_flight_event = None;
                    }
                }
                if removed && self.mqtt.is_connected() {
                    self.try_send_outbox_head(true).await;
                }
            }
            // Host-handled safety, infra & direct hardware RPCs (real daemon Result ACKs, C4).
            BoxCommand::Ping => {
                let ack = match self.d.board.call::<proto::BoardPing>(()).await {
                    Ok(rtt) => CommandAck {
                        req_id: env.req_id,
                        ok: true,
                        message: None,
                        rtt_ms: Some(rtt as u64),
                    },
                    Err(_) => CommandAck {
                        req_id: env.req_id,
                        ok: true,
                        message: Some("ec21 ok (stm32 link down)".into()),
                        rtt_ms: Some(0),
                    },
                };
                warn_err("mqtt.ack", self.mqtt.publish_ack(&ack).await);
            }
            BoxCommand::SetClaimNfc { uri, code } => {
                let ack = match self.write_claim_nfc_verified(&uri, &code).await {
                    Ok(true) => CommandAck {
                        req_id: env.req_id,
                        ok: true,
                        message: Some("NFC tag written & verified".into()),
                        rtt_ms: None,
                    },
                    Ok(false) => CommandAck {
                        req_id: env.req_id,
                        ok: true,
                        message: Some("NFC tag already up to date".into()),
                        rtt_ms: None,
                    },
                    Err(e) => CommandAck {
                        req_id: env.req_id,
                        ok: false,
                        message: Some(e),
                        rtt_ms: None,
                    },
                };
                warn_err("mqtt.ack", self.mqtt.publish_ack(&ack).await);
            }
            BoxCommand::SetGnss {
                enabled,
                interval_ms,
            } => {
                let res = if enabled {
                    self.d
                        .modem
                        .call::<proto::GnssStart>(proto::GnssStartParams { interval_ms })
                        .await
                        .map(drop)
                } else {
                    self.d.modem.call::<proto::GnssStop>(()).await.map(drop)
                };
                warn_err(
                    "mqtt.ack",
                    self.mqtt.publish_ack(&result_ack(env.req_id, res)).await,
                );
            }
            BoxCommand::PlaySound { name, repeat } => {
                let p = proto::SoundParams::new(name).repeat(repeat);
                let res = self.d.board.call::<proto::BoardSound>(p).await;
                warn_err(
                    "mqtt.ack",
                    self.mqtt.publish_ack(&result_ack(env.req_id, res)).await,
                );
            }
            BoxCommand::PlayRtttl { tune, repeat } => {
                let p = proto::RtttlParams::new(tune).repeat(repeat);
                let res = self.d.board.call::<proto::BoardRtttl>(p).await;
                warn_err(
                    "mqtt.ack",
                    self.mqtt.publish_ack(&result_ack(env.req_id, res)).await,
                );
            }
            BoxCommand::BuzzerStop => {
                let res = self.d.board.call::<proto::BoardBuzzerStop>(()).await;
                warn_err(
                    "mqtt.ack",
                    self.mqtt.publish_ack(&result_ack(env.req_id, res)).await,
                );
            }
            BoxCommand::SetVolume { percent } => {
                let res = self
                    .d
                    .board
                    .call::<proto::BoardVolume>(proto::VolumeParams { percent })
                    .await;
                warn_err(
                    "mqtt.ack",
                    self.mqtt.publish_ack(&result_ack(env.req_id, res)).await,
                );
            }
            BoxCommand::SendSms { to, text } => {
                let p = proto::SmsSendParams { to, text };
                let res = self
                    .d
                    .modem
                    .call_timeout::<proto::SmsSend>(p, Duration::from_secs(90))
                    .await
                    .map(drop);
                warn_err(
                    "mqtt.ack",
                    self.mqtt.publish_ack(&result_ack(env.req_id, res)).await,
                );
            }
            BoxCommand::PrefetchAudio {
                clip_url,
                clip_sha256,
            } => {
                let ack = if let Err(e) =
                    wasm_host::validate_allowed_origin(&clip_url, &self.cfg.allowed_download_hosts)
                {
                    CommandAck {
                        req_id: env.req_id,
                        ok: false,
                        message: Some(e),
                        rtt_ms: None,
                    }
                } else {
                    let _audio_guard = self.audio_lock.lock().await;
                    let pinned = self.st.lock().unwrap().pinned_audio.clone();
                    match audio_cache::ensure_clip(
                        &self.cfg.data_dir,
                        &clip_url,
                        &clip_sha256,
                        pinned.as_deref(),
                    )
                    .await
                    {
                        Ok(path) => CommandAck {
                            req_id: env.req_id,
                            ok: true,
                            message: Some(format!("cached {}", path.display())),
                            rtt_ms: None,
                        },
                        Err(e) => CommandAck {
                            req_id: env.req_id,
                            ok: false,
                            message: Some(e),
                            rtt_ms: None,
                        },
                    }
                };
                warn_err("mqtt.ack", self.mqtt.publish_ack(&ack).await);
            }
            BoxCommand::PlaceCall {
                to,
                clip_url,
                clip_sha256,
                ring_timeout_secs,
            } => {
                let _guard = self.call_lock.lock().await;
                let ack = self
                    .handle_place_call(
                        env.req_id,
                        &to,
                        &clip_url,
                        &clip_sha256,
                        ring_timeout_secs,
                    )
                    .await;
                warn_err("mqtt.ack", self.mqtt.publish_ack(&ack).await);
            }
            BoxCommand::PowerOff { .. } => {
                let ack = CommandAck {
                    req_id: env.req_id,
                    ok: true,
                    message: Some("powering off".into()),
                    rtt_ms: None,
                };
                let _ = self.mqtt.publish_ack(&ack).await;
                let _ = tokio::process::Command::new("/sbin/poweroff").status().await;
            }
            BoxCommand::UpdateWasm { url, sha256 } => {
                let _guard = self.ota_lock.lock().await;
                let ack = self.handle_ota_update(env.req_id, &url, &sha256).await;
                warn_err("mqtt.ack", self.mqtt.publish_ack(&ack).await);
            }
            // Game-stateful commands go through `box-logic` (also mirroring authoritative state in host, R5).
            cmd => {
                {
                    let mut st = self.st.lock().unwrap();
                    match &cmd {
                        BoxCommand::StartCurse(job) => {
                            if !st.curse_jobs.iter().any(|j| j.curse_id == job.curse_id) {
                                st.curse_jobs.push(job.clone());
                            }
                        }
                        BoxCommand::CancelCurse { curse_id } => {
                            st.curse_jobs.retain(|j| j.curse_id != *curse_id);
                        }
                        BoxCommand::SyncCurses { active } => {
                            st.curse_jobs = active.clone();
                        }
                        BoxCommand::SetRibbonLock {
                            enabled,
                            accel_mg,
                            gyro_dps,
                        } => {
                            st.ribbon_cfg = Some((*enabled, *accel_mg, *gyro_dps));
                        }
                        _ => {}
                    }
                }
                self.dispatch_guest(GuestInput::Command {
                    now_unix: unix_now(),
                    req_id: env.req_id,
                    cmd,
                })
                .await;
            }
        }
    }

    async fn handle_place_call(
        &self,
        req_id: String,
        to: &str,
        clip_url: &str,
        clip_sha256: &str,
        ring_timeout_secs: u16,
    ) -> CommandAck {
        if let Err(e) =
            wasm_host::validate_allowed_origin(clip_url, &self.cfg.allowed_download_hosts)
        {
            return CommandAck {
                req_id,
                ok: false,
                message: Some(e),
                rtt_ms: None,
            };
        }

        let clip_path = {
            let _audio_guard = self.audio_lock.lock().await;
            let pinned = self.st.lock().unwrap().pinned_audio.clone();
            match audio_cache::ensure_clip(
                &self.cfg.data_dir,
                clip_url,
                clip_sha256,
                pinned.as_deref(),
            )
            .await
            {
                Ok(p) => {
                    // Pin while still holding `audio_lock` so concurrent PrefetchAudio can never evict it (R8).
                    self.st.lock().unwrap().pinned_audio = Some(p.clone());
                    p
                }
                Err(e) => {
                    tracing::warn!("call audio fetch failed: {e}");
                    return CommandAck {
                        req_id,
                        ok: false,
                        message: Some(e),
                        rtt_ms: None,
                    };
                }
            }
        };

        let ack = self
            .run_volte_call(req_id, to, &clip_path, ring_timeout_secs)
            .await;
        self.st.lock().unwrap().pinned_audio = None;
        ack
    }

    async fn run_volte_call(
        &self,
        req_id: String,
        to: &str,
        clip_path: &PathBuf,
        ring_timeout_secs: u16,
    ) -> CommandAck {
        // Observe already-subscribed modem events without calling subscribe() again (C1)!
        let mut call_events = match self.d.modem.events() {
            Ok(rx) => rx,
            Err(e) => {
                return CommandAck {
                    req_id,
                    ok: false,
                    message: Some(format!("modem event receiver unavailable: {e}")),
                    rtt_ms: None,
                };
            }
        };

        tracing::info!(
            "dialing VoLTE call to {} (clip {})",
            redact_phone(to),
            clip_path.display()
        );
        let call = match self
            .d
            .modem
            .call::<proto::CallDial>(proto::CallDialParams {
                number: to.to_string(),
            })
            .await
        {
            Ok(c) => c,
            Err(e) => {
                return CommandAck {
                    req_id,
                    ok: false,
                    message: Some(format!("call.dial failed: {e}")),
                    rtt_ms: None,
                };
            }
        };

        let call_id = call.id;
        let answered = match call.state {
            proto::CallState::Active => Ok(true),
            proto::CallState::Ending | proto::CallState::Ended => {
                Err("call ended immediately".to_string())
            }
            _ => {
                let wait_limit = Duration::from_secs(ring_timeout_secs.max(5) as u64);
                let wait_res = tokio::time::timeout(wait_limit, async {
                    loop {
                        match call_events.recv().await {
                            Ok(Event::Call(vc)) if vc.id == call_id => match vc.state {
                                proto::CallState::Active => return Ok(true),
                                proto::CallState::Ending | proto::CallState::Ended => {
                                    return Ok(false);
                                }
                                _ => {}
                            },
                            Ok(_) => {}
                            Err(RecvError::Lagged(_)) => {
                                // Reconcile live call state via call.list if broadcast lagged (Q4).
                                if let Ok(list) = self.d.modem.call::<proto::CallList>(()).await {
                                    match list.into_iter().find(|c| c.id == call_id) {
                                        Some(c) if c.state == proto::CallState::Active => {
                                            return Ok(true);
                                        }
                                        Some(c)
                                            if matches!(
                                                c.state,
                                                proto::CallState::Ending | proto::CallState::Ended
                                            ) =>
                                        {
                                            return Ok(false);
                                        }
                                        None => return Ok(false),
                                        _ => {}
                                    }
                                }
                            }
                            Err(RecvError::Closed) => return Err("modem event stream closed"),
                        }
                    }
                })
                .await;

                match wait_res {
                    Ok(Ok(true)) => Ok(true),
                    Ok(Ok(false)) => Err("call ended before answer".to_string()),
                    Ok(Err(e)) => {
                        let _ = self
                            .d
                            .modem
                            .call::<proto::CallHangup>(proto::CallIdParams::id(call_id))
                            .await;
                        Err(e.to_string())
                    }
                    Err(_) => {
                        let _ = self
                            .d
                            .modem
                            .call::<proto::CallHangup>(proto::CallIdParams::id(call_id))
                            .await;
                        Err("call unanswered (ring timeout)".to_string())
                    }
                }
            }
        };

        if let Err(msg) = answered {
            tracing::warn!("call {call_id} to {} did not connect: {msg}", redact_phone(to));
            return CommandAck {
                req_id,
                ok: false,
                message: Some(msg),
                rtt_ms: None,
            };
        }

        let play_params =
            proto::CallPlayParams::new(clip_path.to_string_lossy().into_owned())
                .with_id(call_id)
                .wait();
        let play_res = self
            .d
            .modem
            .call_timeout::<proto::CallPlay>(play_params, Duration::from_secs(120))
            .await;

        warn_err(
            "call.hangup",
            self.d
                .modem
                .call::<proto::CallHangup>(proto::CallIdParams::id(call_id))
                .await,
        );

        match play_res {
            Ok(()) => {
                tracing::info!("call {call_id} to {} finished playing clip", redact_phone(to));
                CommandAck {
                    req_id,
                    ok: true,
                    message: Some("call answered & clip played".into()),
                    rtt_ms: None,
                }
            }
            Err(e) => {
                tracing::warn!("call.play failed on call {call_id}: {e}");
                CommandAck {
                    req_id,
                    ok: false,
                    message: Some(format!("call.play failed: {e}")),
                    rtt_ms: None,
                }
            }
        }
    }

    async fn handle_ota_update(&self, req_id: String, url: &str, expected_sha: &str) -> CommandAck {
        if let Err(e) = wasm_host::validate_allowed_origin(url, &self.cfg.allowed_download_hosts) {
            tracing::warn!("OTA origin rejected: {e}");
            return CommandAck {
                req_id,
                ok: false,
                message: Some(e),
                rtt_ms: None,
            };
        }

        tracing::info!(
            "OTA WASM update requested from {} (sha256 {})",
            url,
            wasm_host::short_sha(expected_sha)
        );
        let bytes = match wasm_host::download_http(url, MAX_OTA_WASM_BYTES, OTA_DOWNLOAD_TIMEOUT)
            .await
        {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!("OTA download failed: {e}");
                return CommandAck {
                    req_id,
                    ok: false,
                    message: Some(e),
                    rtt_ms: None,
                };
            }
        };

        let init = self.init_input();
        let swap_res = {
            let mut host = self.wasm.lock().unwrap();
            host.stage_and_swap(bytes, expected_sha, &init)
        };

        match swap_res {
            Ok((new_sha, init_actions)) => {
                tracing::info!("OTA WASM hot-swapped to {}", wasm_host::short_sha(&new_sha));
                // Preserve host-mirrored active curses during fresh Init before replaying them (C1)!
                self.execute_actions_inner(init_actions, true).await;
                self.replay_host_enforcement_state().await;
                self.publish_online_status().await;
                CommandAck {
                    req_id,
                    ok: true,
                    message: Some(format!("WASM updated to {}", wasm_host::short_sha(&new_sha))),
                    rtt_ms: None,
                }
            }
            Err(e) => {
                tracing::warn!("OTA stage/swap rejected: {e}");
                CommandAck {
                    req_id,
                    ok: false,
                    message: Some(e),
                    rtt_ms: None,
                }
            }
        }
    }
}

fn map_fix(f: &proto::GnssFix) -> BoxGnssFix {
    BoxGnssFix {
        latitude: f.latitude,
        longitude: f.longitude,
        accuracy_m: f.accuracy_m,
        altitude_m: f.altitude_m,
        speed_mps: f.speed_mps,
        heading_deg: f.heading_deg,
        satellites_used: f.satellites_used,
        utc_ms: f.utc_ms,
    }
}

fn result_ack<E: std::fmt::Display>(req_id: String, res: Result<(), E>) -> CommandAck {
    match res {
        Ok(()) => CommandAck {
            req_id,
            ok: true,
            message: None,
            rtt_ms: None,
        },
        Err(e) => CommandAck {
            req_id,
            ok: false,
            message: Some(e.to_string()),
            rtt_ms: None,
        },
    }
}

fn warn_err<T, E: std::fmt::Display>(what: &str, res: Result<T, E>) {
    if let Err(e) = res {
        tracing::warn!("{what}: {e}");
    }
}

fn redact_phone(phone: &str) -> String {
    let trimmed = phone.trim();
    if trimmed.len() <= 4 {
        return "****".to_string();
    }
    let tail = &trimmed[trimmed.len() - 4..];
    format!("***{tail}")
}

fn redact_command_summary(cmd: &BoxCommand) -> String {
    match cmd {
        BoxCommand::Ping => "Ping".to_string(),
        BoxCommand::SetGnss { enabled, interval_ms } => {
            format!("SetGnss(enabled={enabled}, interval_ms={interval_ms:?})")
        }
        BoxCommand::SetClaimNfc { .. } => "SetClaimNfc([redacted])".to_string(),
        BoxCommand::SetRibbonLock { enabled, .. } => format!("SetRibbonLock(enabled={enabled})"),
        BoxCommand::StartCurse(job) => format!("StartCurse(curse_id={})", job.curse_id),
        BoxCommand::CancelCurse { curse_id } => format!("CancelCurse(curse_id={curse_id})"),
        BoxCommand::SyncCurses { active } => format!("SyncCurses(count={})", active.len()),
        BoxCommand::SetGuard { check, levels, .. } => {
            format!("SetGuard(check={check:?}, levels={})", levels.len())
        }
        BoxCommand::SetLed(mode) => format!("SetLed({mode:?})"),
        BoxCommand::PlaySound { name, repeat } => format!("PlaySound(name={name}, repeat={repeat})"),
        BoxCommand::PlayRtttl { repeat, .. } => format!("PlayRtttl(repeat={repeat})"),
        BoxCommand::BuzzerStop => "BuzzerStop".to_string(),
        BoxCommand::SetVolume { percent } => format!("SetVolume({percent}%)"),
        BoxCommand::SendSms { to, .. } => format!("SendSms(to={}, body=[redacted])", redact_phone(to)),
        BoxCommand::PlaceCall { to, clip_sha256, .. } => format!(
            "PlaceCall(to={}, clip={})",
            redact_phone(to),
            wasm_host::short_sha(clip_sha256)
        ),
        BoxCommand::PrefetchAudio { clip_sha256, .. } => {
            format!("PrefetchAudio(clip={})", wasm_host::short_sha(clip_sha256))
        }
        BoxCommand::UpdateWasm { sha256, .. } => {
            format!("UpdateWasm(sha={})", wasm_host::short_sha(sha256))
        }
        BoxCommand::AckEvent { event_id } => format!("AckEvent({event_id})"),
        BoxCommand::PowerOff { wake_on_nfc } => format!("PowerOff(wake_on_nfc={wake_on_nfc})"),
    }
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs() as i64)
}
