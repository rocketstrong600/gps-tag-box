//! Loopback-only test peer for the server's end2end/live_box.py.
//! Use the daemon transport and protocol, with no modem, NFC or hardware access.
//! stdin accepts one JSON telemetry or event object per line. stdout carries
//! simulated commands (including synthetic test messages) to the test runner.
#[path = "../src/mqtt.rs"]
mod mqtt;

use box_proto::{BoxCommand, BoxEventEnvelope, BoxOnlineStatus, BoxTelemetry, CommandAck};
use mqtt::{MqttHandle, MqttSignal};
use std::{env, io::BufRead};

#[derive(serde::Deserialize)]
#[serde(rename_all = "snake_case")]
enum Input {
    Telemetry(BoxTelemetry),
    Event(BoxEventEnvelope),
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), String> {
    let (client, mut signals) = MqttHandle::start(
        "testbox".into(),
        "127.0.0.1".into(),
        env::var("TEST_MQTT_PORT").unwrap().parse().unwrap(),
        Some("box".into()),
        Some(env::var("TEST_MQTT_PASSWORD").unwrap()),
    );
    let (tx, mut input) = tokio::sync::mpsc::channel(8);
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines() {
            let item = serde_json::from_str::<Input>(&line.unwrap()).unwrap();
            if tx.blocking_send(item).is_err() {
                break;
            }
        }
    });
    loop {
        tokio::select! {
            signal = signals.recv() => match signal {
                Some(MqttSignal::Connected) => {
                    assert!(client.is_connected());
                    client.publish_status(&BoxOnlineStatus::Online {
                        protocol_version: box_proto::PROTOCOL_VERSION,
                        firmware: Some("test".into()),
                        imei: None, power_on: None, stm32_link_up: false, wasm_sha256: None,
                    }).await?;
                }
                Some(MqttSignal::Command(c)) => {
                    println!("{}", serde_json::to_string(&c.cmd).unwrap());
                    // Decline voice calls to exercise the server's SMS fallback.
                    client.publish_ack(&CommandAck {
                        req_id: c.req_id,
                        ok: !matches!(c.cmd, BoxCommand::PlaceCall { .. }),
                        message: None, rtt_ms: None,
                    }).await?;
                }
                _ => return Err("Test broker disconnected".into()),
            },
            item = input.recv() => match item {
                Some(Input::Telemetry(t)) => client.publish_telemetry(&t).await?,
                Some(Input::Event(e)) => client.publish_event(&e).await?,
                None => return Ok(()),
            }
        }
    }
}
