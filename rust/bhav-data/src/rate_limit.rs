use std::{sync::Arc, time::Duration};

use tokio::time::{Instant, sleep_until};

/// Strictly space attempts so no rolling one-second window can exceed the
/// INDstocks limit of five data requests.
pub const INDSTOCKS_MIN_REQUEST_SPACING: Duration = Duration::from_millis(210);

#[derive(Clone, Debug)]
pub struct Pacer {
    spacing: Duration,
    next_slot: Option<Instant>,
}

impl Pacer {
    pub fn new(spacing: Duration) -> Self {
        Self {
            spacing,
            next_slot: None,
        }
    }

    pub fn reserve_at(&mut self, now: Instant) -> Instant {
        let slot = self.next_slot.map_or(now, |next| next.max(now));
        self.next_slot = Some(slot + self.spacing);
        slot
    }
}

#[derive(Clone, Debug)]
pub struct RequestRateLimiter {
    pacer: Arc<tokio::sync::Mutex<Pacer>>,
}

impl Default for RequestRateLimiter {
    fn default() -> Self {
        Self::with_spacing(INDSTOCKS_MIN_REQUEST_SPACING)
    }
}

impl RequestRateLimiter {
    pub fn with_spacing(spacing: Duration) -> Self {
        Self {
            pacer: Arc::new(tokio::sync::Mutex::new(Pacer::new(spacing))),
        }
    }

    /// Wait for this HTTP attempt's shared slot. Call before every retry too.
    pub async fn wait_turn(&self) {
        let slot = self.pacer.lock().await.reserve_at(Instant::now());
        sleep_until(slot).await;
    }
}
