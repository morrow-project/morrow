use super::super::wal_runtime::WalRuntime;
use super::super::wal_sync_clock::SyncClock;
use crate::wal::Wal;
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

#[tokio::test]
async fn flush_due_sends_no_wal_request_while_recently_synced() {
    let directory = tempfile::tempdir().unwrap();
    let (wal, _) = Wal::open(directory.path(), Duration::from_secs(3600), 96).unwrap();
    let runtime = WalRuntime::new(wal);
    let before = runtime.status(0, 0).flushes;

    runtime.flush_due().await.unwrap();

    assert_eq!(runtime.status(0, 0).flushes, before);
}

#[tokio::test]
async fn flush_due_fsyncs_once_the_interval_has_elapsed() {
    let directory = tempfile::tempdir().unwrap();
    let (wal, _) = Wal::open(directory.path(), Duration::from_millis(5), 96).unwrap();
    let runtime = WalRuntime::new(wal);
    let before = runtime.status(0, 0).flushes;

    tokio::time::sleep(Duration::from_millis(20)).await;
    runtime.flush_due().await.unwrap();

    assert!(runtime.status(0, 0).flushes > before);
}
