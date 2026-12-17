//! `rumqttc` MQTT transport for `gps-tag-box` (LWT Offline, retained Online, QoS 1 cmd/ack/event).

use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Duration;

use box_proto::{
    topic_for, BoxChannel, BoxEventEnvelope, BoxOnlineStatus, BoxTelemetry, CommandAck,
    CommandEnvelope,
};
use rumqttc::{AsyncClient, Event, LastWill, MqttOptions, Packet, QoS};
use tokio::sync::mpsc;

pub enum MqttSignal {
    Connected,
    Disconnected,
    Command(CommandEnvelope),
}

#[derive(Clone)]
pub struct MqttHandle {
    box_id: String,
    client: AsyncClient,
    connected: Arc<AtomicBool>,
}

impl MqttHandle {
    pub fn start(
        box_id: String,
        host: String,
        port: u16,
        username: Option<String>,
        password: Option<String>,
    ) -> (Self, mpsc::Receiver<MqttSignal>) {
        let client_id = format!("gpstag-{box_id}");
        let mut opts = MqttOptions::new(client_id, host, port);
        opts.set_keep_alive(Duration::from_secs(20));

        if let Some(user) = username.filter(|u| !u.is_empty()) {
            opts.set_credentials(user, password.unwrap_or_default());
        }

        let lwt_payload = serde_json::to_vec(&BoxOnlineStatus::Offline {
            reason: Some("connection_lost".into()),
        })
        .unwrap_or_default();
        opts.set_last_will(LastWill::new(
            topic_for(&box_id, BoxChannel::Status),
            lwt_payload,
            QoS::AtLeastOnce,
            true,
        ));

        let (client, mut eventloop) = AsyncClient::new(opts, 64);
        let connected = Arc::new(AtomicBool::new(false));
        let (sig_tx, sig_rx) = mpsc::channel(64);

        let cmd_topic = topic_for(&box_id, BoxChannel::Cmd);
        let sub_client = client.clone();
        let conn_flag = connected.clone();

        tokio::spawn(async move {
            loop {
                match eventloop.poll().await {
                    Ok(Event::Incoming(Packet::ConnAck(_))) => {
                        tracing::info!("MQTT connected; subscribing to {cmd_topic}");
                        // Spawn subscribe off the poll loop so a full client queue can never deadlock eventloop.poll() (R3).
                        // Wait for SubAck before announcing readiness so initial NFC sync never races ahead of subscription (R1).
                        let c = sub_client.clone();
                        let topic = cmd_topic.clone();
                        tokio::spawn(async move {
                            if let Err(e) = c.subscribe(&topic, QoS::AtLeastOnce).await {
                                tracing::warn!("MQTT subscribe failed: {e}");
                            }
                        });
                    }
                    Ok(Event::Incoming(Packet::SubAck(_))) => {
                        let was = conn_flag.swap(true, Ordering::Relaxed);
                        if !was {
                            tracing::info!("MQTT subscription active on {cmd_topic}");
                            if sig_tx.try_send(MqttSignal::Connected).is_err() {
                                tracing::warn!("MQTT signal queue full; dropped Connected signal");
                            }
                        }
                    }
                    Ok(Event::Incoming(Packet::Publish(p))) => {
                        match serde_json::from_slice::<CommandEnvelope>(&p.payload) {
                            Ok(env) => {
                                if sig_tx.try_send(MqttSignal::Command(env)).is_err() {
                                    tracing::warn!("MQTT command queue full; dropping incoming command");
                                }
                            }
                            Err(e) => tracing::warn!("bad command JSON on {}: {e}", p.topic),
                        }
                    }
                    Ok(_) => {}
                    Err(e) => {
                        let was = conn_flag.swap(false, Ordering::Relaxed);
                        if was {
                            tracing::warn!("MQTT disconnected: {e}");
                            let _ = sig_tx.try_send(MqttSignal::Disconnected);
                        } else {
                            tracing::debug!("MQTT connect retry: {e}");
                        }
                        tokio::time::sleep(Duration::from_secs(2)).await;
                    }
                }
            }
        });

        let handle = Self {
            box_id,
            client,
            connected,
        };
        (handle, sig_rx)
    }

    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Relaxed)
    }

    pub async fn publish_status(&self, status: &BoxOnlineStatus) -> Result<(), String> {
        let payload = serde_json::to_vec(status).map_err(|e| e.to_string())?;
        self.client
            .publish(
                topic_for(&self.box_id, BoxChannel::Status),
                QoS::AtLeastOnce,
                true,
                payload,
            )
            .await
            .map_err(|e| e.to_string())
    }

    pub async fn publish_telemetry(&self, telemetry: &BoxTelemetry) -> Result<(), String> {
        let payload = serde_json::to_vec(telemetry).map_err(|e| e.to_string())?;
        self.client
            .publish(
                topic_for(&self.box_id, BoxChannel::Telemetry),
                QoS::AtMostOnce,
                false,
                payload,
            )
            .await
            .map_err(|e| e.to_string())
    }

    pub async fn publish_event(&self, env: &BoxEventEnvelope) -> Result<(), String> {
        let payload = serde_json::to_vec(env).map_err(|e| e.to_string())?;
        self.client
            .publish(
                topic_for(&self.box_id, BoxChannel::Event),
                QoS::AtLeastOnce,
                false,
                payload,
            )
            .await
            .map_err(|e| e.to_string())
    }

    pub async fn publish_ack(&self, ack: &CommandAck) -> Result<(), String> {
        let payload = serde_json::to_vec(ack).map_err(|e| e.to_string())?;
        self.client
            .publish(
                topic_for(&self.box_id, BoxChannel::Ack),
                QoS::AtLeastOnce,
                false,
                payload,
            )
            .await
            .map_err(|e| e.to_string())
    }
}
