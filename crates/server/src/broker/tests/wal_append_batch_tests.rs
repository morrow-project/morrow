use super::super::wal_append_batch::{
    collect_partition_append_batch, partition_append_batch_delay,
};
use super::super::wal_runtime::{PartitionReply, WalCommand};
use crate::wal::PartitionAppendRecord;
use std::sync::mpsc;

fn append(seq: u64, partition: u32) -> PartitionAppendRecord {
    PartitionAppendRecord {
        seq,
        stream: "orders".to_string(),
        partition,
        offset: seq,
        subject: "orders/created".to_string(),
    }
}

fn queued_append(
    seq: u64,
    partition: u32,
) -> (WalCommand, mpsc::Receiver<crate::error::Result<()>>) {
    let (response, outcome) = mpsc::channel();
    (
        WalCommand::PartitionAppend(append(seq, partition), PartitionReply::Blocking(response)),
        outcome,
    )
}

#[test]
fn batch_window_defaults_to_zero_so_idle_appends_never_wait() {
    if std::env::var_os("MORROW_WAL_PARTITION_APPEND_BATCH_DELAY_MS").is_none() {
        assert!(partition_append_batch_delay().is_zero());
    }
}

#[test]
fn lone_append_returns_without_waiting_for_more_records() {
    let (_sender, receiver) = mpsc::sync_channel::<WalCommand>(8);
    let (response, _outcome) = mpsc::channel();
    let batch =
        collect_partition_append_batch(append(1, 0), PartitionReply::Blocking(response), &receiver);
    assert_eq!(batch.records.len(), 1);
    assert_eq!(batch.responses.len(), 1);
    assert!(batch.pending.is_none());
}

#[test]
fn already_queued_compatible_appends_join_the_batch() {
    let (sender, receiver) = mpsc::sync_channel::<WalCommand>(8);
    let (queued, _outcome) = queued_append(2, 0);
    sender.send(queued).unwrap();
    let (queued, _outcome) = queued_append(3, 0);
    sender.send(queued).unwrap();
    let (response, _first) = mpsc::channel();
    let batch =
        collect_partition_append_batch(append(1, 0), PartitionReply::Blocking(response), &receiver);
    let seqs: Vec<u64> = batch.records.iter().map(|record| record.seq).collect();
    assert_eq!(seqs, vec![1, 2, 3]);
    assert!(batch.pending.is_none());
}

#[test]
fn other_partition_command_stops_the_batch_and_is_kept_pending() {
    let (sender, receiver) = mpsc::sync_channel::<WalCommand>(8);
    let (queued, _outcome) = queued_append(2, 1);
    sender.send(queued).unwrap();
    let (response, _first) = mpsc::channel();
    let batch =
        collect_partition_append_batch(append(1, 0), PartitionReply::Blocking(response), &receiver);
    assert_eq!(batch.records.len(), 1);
    match batch.pending {
        Some(WalCommand::PartitionAppend(record, _)) => assert_eq!(record.partition, 1),
        _ => panic!("expected the other-partition append to remain pending"),
    }
}
