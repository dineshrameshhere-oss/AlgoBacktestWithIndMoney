use std::time::Duration;

use bhav_data::rate_limit::Pacer;
use tokio::time::Instant;

#[test]
fn pacing_serializes_attempts_and_does_not_burst_after_a_pause() {
    let mut pacer = Pacer::new(Duration::from_millis(210));
    let start = Instant::now();
    assert_eq!(pacer.reserve_at(start), start);
    assert_eq!(pacer.reserve_at(start), start + Duration::from_millis(210));
    assert_eq!(
        pacer.reserve_at(start + Duration::from_millis(50)),
        start + Duration::from_millis(420)
    );
    assert_eq!(
        pacer.reserve_at(start + Duration::from_millis(900)),
        start + Duration::from_millis(900)
    );
}
