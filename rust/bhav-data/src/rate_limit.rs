use std::{sync::Arc, time::Duration};

use tokio::time::{Instant, sleep_until};

/// Strictly space attempts so no rolling one-second window can exceed the
/// INDstocks limit of five data requests.
pub const INDSTOCKS_MIN_REQUEST_SPACING: Duration = Duration::from_millis(500);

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

    pub fn defer_until(&mut self, until: Instant) {
        self.next_slot = Some(self.next_slot.map_or(until, |next| next.max(until)));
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

    pub async fn defer_for(&self, duration: Duration) {
        self.pacer
            .lock()
            .await
            .defer_until(Instant::now() + duration);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rate_limit_cooldown_pushes_future_requests_back() {
        let now = Instant::now();
        let mut pacer = Pacer::new(Duration::from_millis(500));
        pacer.defer_until(now + Duration::from_secs(10));
        assert!(pacer.reserve_at(now + Duration::from_secs(1)) >= now + Duration::from_secs(10));
    }
}
