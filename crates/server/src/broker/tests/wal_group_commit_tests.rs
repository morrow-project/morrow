use super::super::wal_runtime::WalRuntime;
use crate::wal::Wal;
use std::time::Duration;

#[tokio::test]
async fn concurrent_flushes_join_one_group_commit_epoch() {
    let directory = tempfile::tempdir().unwrap();
    let (wal, _) = Wal::open(directory.path(), Duration::from_millis(1), 96).unwrap();
    let runtime = WalRuntime::new(wal);
    let before = runtime.status(0, 0).flushes;

    let first = runtime.clone();
    let second = runtime.clone();
    let (left, right) = tokio::join!(
        first.flush_grouped(Duration::from_millis(5)),
        second.flush_grouped(Duration::from_millis(5)),
    );
    left.unwrap();
    right.unwrap();

    assert_eq!(runtime.status(0, 0).flushes, before + 1);
}
