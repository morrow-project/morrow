use super::super::wal_sync_clock::SyncClock;
use std::time::{Duration, Instant};

#[test]
fn sync_clock_is_due_only_after_the_interval_since_last_sync() {
    let interval = Duration::from_millis(20);
    let clock = SyncClock::new(Instant::now(), interval);
    assert!(!clock.sync_due());
    std::thread::sleep(interval + Duration::from_millis(10));
    assert!(clock.sync_due());
    clock.record_sync(Instant::now());
    assert!(!clock.sync_due());
}
