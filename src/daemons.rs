//! Connections to `ec21d` and `ec21-boardd` with retry while they start or respawn.

use std::time::Duration;

use ec21_client::{proto, Client};

pub const CALL_TIMEOUT: Duration = Duration::from_secs(20);

pub struct Daemons {
    /// `ec21d`: modem, LTE data, GNSS, SMS, calls, EC21 TLMM GPIO (Pin 3).
    pub modem: Client,
    /// `ec21-boardd`: STM32 supervisor (buzzer, LED, IMU guards, NFC tag, watchdog).
    pub board: Client,
}

impl Daemons {
    pub async fn connect(on_retry: impl Fn()) -> Self {
        let modem = connect_retry(proto::DEFAULT_SOCKET, &on_retry).await;
        let board = connect_retry(proto::BOARD_SOCKET, &on_retry).await;
        Self { modem, board }
    }
}

async fn connect_retry(path: &str, on_retry: &impl Fn()) -> Client {
    let mut delay = Duration::from_millis(500);
    loop {
        match connect(path).await {
            Ok(c) => return c,
            Err(e) => tracing::debug!("{path}: {e}; retrying in {delay:?}"),
        }
        on_retry();
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(Duration::from_secs(10));
    }
}

async fn connect(path: &str) -> crate::Result<Client> {
    let client = Client::connect(path).await?.with_timeout(CALL_TIMEOUT);
    let hello = proto::HelloParams {
        client: "gps-tag-box".into(),
        version: proto::PROTOCOL_VERSION,
    };
    let reply = client.call::<proto::Hello>(hello).await?;
    if reply.version != proto::PROTOCOL_VERSION {
        tracing::warn!(
            "{} speaks protocol {}, box client {}",
            reply.daemon,
            reply.version,
            proto::PROTOCOL_VERSION
        );
    }
    tracing::info!("connected to {}", reply.daemon);
    Ok(client)
}
