//! OS-thread hang guard: aborts the process if the main event loop stalls so
//! OpenRC `supervise-daemon` respawns it.

use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::{Duration, Instant};

pub struct HangGuard {
    start: Instant,
    last: Arc<AtomicU64>,
}

impl HangGuard {
    pub fn start(limit: Duration) -> Self {
        let start = Instant::now();
        let last = Arc::new(AtomicU64::new(0));
        let seen = last.clone();
        let limit_ms = limit.as_millis() as u64;

        std::thread::Builder::new()
            .name("hang-guard".into())
            .spawn(move || loop {
                std::thread::sleep(Duration::from_secs(1));
                let silent_ms =
                    (start.elapsed().as_millis() as u64).saturating_sub(seen.load(Ordering::Relaxed));
                if silent_ms > limit_ms {
                    eprintln!(
                        "hang guard: main loop silent for {} s; aborting for restart",
                        silent_ms / 1000
                    );
                    std::process::abort();
                }
            })
            .expect("spawn hang guard thread");

        Self { start, last }
    }

    pub fn check_in(&self) {
        self.last
            .store(self.start.elapsed().as_millis() as u64, Ordering::Relaxed);
    }
}
