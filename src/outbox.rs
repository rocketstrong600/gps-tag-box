//! Persistent store-and-forward outbox for `BoxEventEnvelope`s on `/data/`.
//! Survives LTE dead zones and watchdog reboots; server deduplicates by `event_id`.

use std::collections::VecDeque;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use box_proto::{BoxEvent, BoxEventEnvelope};

const MAX_BUFFERED_EVENTS: usize = 1000;

pub struct EventOutbox {
    path: PathBuf,
    boot_tag: String,
    next_seq: u64,
    queue: VecDeque<BoxEventEnvelope>,
}

impl EventOutbox {
    pub fn open(data_dir: impl AsRef<Path>) -> Self {
        let dir = data_dir.as_ref();
        if let Err(e) = fs::create_dir_all(dir) {
            tracing::warn!("could not create data dir {}: {e}", dir.display());
        }
        let path = dir.join("outbox.jsonl");
        let mut queue = VecDeque::new();

        if let Ok(content) = fs::read_to_string(&path) {
            for line in content.lines().filter(|l| !l.trim().is_empty()) {
                match serde_json::from_str::<BoxEventEnvelope>(line) {
                    Ok(env) => queue.push_back(env),
                    Err(e) => tracing::warn!("dropping corrupt outbox line: {e}"),
                }
            }
            if !queue.is_empty() {
                tracing::info!("loaded {} buffered events from {}", queue.len(), path.display());
            }
        }

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        let pid = std::process::id();
        // Mix OS entropy from /dev/urandom so wall-clock resets can never repeat an event_id (R5).
        let rand_u64 = {
            use std::io::Read;
            let mut buf = [0u8; 8];
            if fs::File::open("/dev/urandom")
                .and_then(|mut f| f.read_exact(&mut buf))
                .is_ok()
            {
                u64::from_le_bytes(buf)
            } else {
                now_ms ^ ((pid as u64) << 32)
            }
        };
        let boot_tag = format!("{rand_u64:016x}-{pid:x}");

        Self {
            path,
            boot_tag,
            next_seq: 1,
            queue,
        }
    }

    pub fn push(&mut self, event: BoxEvent, occurred_at_unix: i64) -> BoxEventEnvelope {
        let seq = self.next_seq;
        self.next_seq += 1;
        let env = BoxEventEnvelope {
            event_id: format!("{}:{seq}", self.boot_tag),
            occurred_at_unix,
            event,
        };
        if self.queue.len() >= MAX_BUFFERED_EVENTS {
            tracing::warn!(
                "outbox reached {MAX_BUFFERED_EVENTS} events; evicting oldest unacked event"
            );
            self.queue.pop_front();
        }
        self.queue.push_back(env.clone());
        self.persist();
        env
    }

    pub fn front(&self) -> Option<&BoxEventEnvelope> {
        self.queue.front()
    }

    /// Remove an event anywhere in the queue once the server confirms durable commit (`AckEvent`).
    pub fn ack_event(&mut self, event_id: &str) -> bool {
        if let Some(pos) = self.queue.iter().position(|e| e.event_id == event_id) {
            self.queue.remove(pos);
            self.persist();
            true
        } else {
            false
        }
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.queue.len()
    }

    fn persist(&self) {
        use std::io::Write;
        let tmp = self.path.with_extension("jsonl.tmp");
        let mut buf = String::new();
        for env in &self.queue {
            if let Ok(line) = serde_json::to_string(env) {
                buf.push_str(&line);
                buf.push('\n');
            }
        }
        let res = (|| -> std::io::Result<()> {
            let mut file = fs::File::create(&tmp)?;
            file.write_all(buf.as_bytes())?;
            file.sync_all()?;
            fs::rename(&tmp, &self.path)?;
            Ok(())
        })();
        if let Err(e) = res {
            tracing::warn!("failed to persist outbox {}: {e}", self.path.display());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outbox_persists_and_reloads() {
        let dir = std::env::temp_dir().join(format!("gps-tag-outbox-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);

        let id1 = {
            let mut ob = EventOutbox::open(&dir);
            let e1 = ob.push(BoxEvent::RibbonLockChanged { pulled: true }, 100);
            let _e2 = ob.push(BoxEvent::RibbonLockChanged { pulled: false }, 105);
            assert_eq!(ob.len(), 2);
            e1.event_id
        };

        let mut ob2 = EventOutbox::open(&dir);
        assert_eq!(ob2.len(), 2);
        assert_eq!(ob2.front().unwrap().event_id, id1);
        assert!(ob2.ack_event(&id1));
        assert_eq!(ob2.len(), 1);

        let _ = fs::remove_dir_all(&dir);
    }
}
