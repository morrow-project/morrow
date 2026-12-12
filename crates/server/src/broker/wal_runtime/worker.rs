use super::super::wal_append_batch::{
    PartitionAppendBatch, collect_partition_append_batch, partition_append_estimated_bytes,
};
use super::super::wal_sync_clock::SyncClock;
use super::super::*;
use super::command::*;
use super::fsync;
use std::sync::mpsc;

pub(super) fn wal_worker(
    mut wal: Wal,
    receiver: mpsc::Receiver<WalCommand>,
    sync_clock: Arc<SyncClock>,
    sync_queue: std::sync::Arc<fsync::SyncQueue>,
) {
    let _close_fsync_queue = fsync::CloseOnDrop(sync_queue.clone());
    let mut pending = None;
    loop {
        let command = match pending.take() {
            Some(command) => command,
            None => match receiver.recv() {
                Ok(command) => command,
                Err(_) => break,
            },
        };
        match command {
            WalCommand::PartitionAppend(record, response) => {
                let batch_started = std::time::Instant::now();
                let PartitionAppendBatch {
                    records,
                    responses,
                    pending: next,
                } = collect_partition_append_batch(record, response, &receiver);
                pending = next;
                let batch_result = wal.append_partition_append_batch(&records);
                let outcomes = (0..records.len())
                    .map(|_| match &batch_result {
                        Ok(()) => Ok(()),
                        Err(error) => Err(BrokerError::msg(error.to_string())),
                    })
                    .collect::<Vec<_>>();
                let successful_records = outcomes.iter().filter(|outcome| outcome.is_ok()).count();
                let successful_bytes = records
                    .iter()
                    .zip(outcomes.iter())
                    .filter_map(|(record, outcome)| {
                        outcome
                            .is_ok()
                            .then_some(partition_append_estimated_bytes(record) as u64)
                    })
                    .sum();
                wal.note_partition_append_batch_timing(
                    successful_records as u64,
                    successful_bytes,
                    batch_started.elapsed().as_micros() as u64,
                );
                for (response, outcome) in responses.into_iter().zip(outcomes) {
                    let _ = response.send(outcome);
                }
            }
            WalCommand::PartitionAppendBatch(records, response) => {
                let mut successful_records = 0u64;
                let mut successful_bytes = 0u64;
                let result = wal.append_partition_append_batch(&records);
                if result.is_ok() {
                    successful_records = records.len() as u64;
                    successful_bytes = records
                        .iter()
                        .map(|record| partition_append_estimated_bytes(record) as u64)
                        .sum();
                }
                wal.note_partition_append_batch(successful_records, successful_bytes);
                let _ = response.send(result);
            }
            WalCommand::ConsumerUpsert(record, response) => {
                let _ = response.send(wal.append_consumer_upsert(&record));
            }
            WalCommand::ConsumerCursor(record, response) => {
                let _ = response.send(wal.append_consumer_cursor(&record));
            }
            WalCommand::ConsumerCursorDelta(record, response) => {
                let _ = response.send(wal.append_consumer_cursor_delta(&record));
            }
            WalCommand::ConsumerDelete(consumer_id, response) => {
                let _ = response.send(wal.append_consumer_delete(&consumer_id));
            }
            WalCommand::DeliveryAttempt {
                seq,
                consumer_id,
                deadline_ms,
                attempt,
                response,
            } => {
                let _ = response.send(wal.append_delivery_attempt(
                    seq,
                    &consumer_id,
                    deadline_ms,
                    attempt,
                ));
            }
            WalCommand::DeliveryLease(record, response) => {
                let _ = response.send(wal.append_delivery_lease(&record));
            }
            WalCommand::DeliveryBatch { entries, response } => {
                let result = entries
                    .into_iter()
                    .map(|entry| {
                        let lease = wal.append_delivery_attempt(
                            entry.seq,
                            &entry.consumer_id,
                            entry.deadline_ms,
                            entry.attempt,
                        )?;
                        wal.append_consumer_cursor(&entry.cursors)?;
                        Ok(lease)
                    })
                    .collect();
                let _ = response.send(result);
            }
            WalCommand::Ack {
                seq,
                consumer_id,
                delivery_id,
                response,
            } => {
                let result = wal.append_ack(seq, &consumer_id, delivery_id).map(|_| ());
                let _ = response.send(result);
            }
            WalCommand::DeadLetter(record, response) => {
                let _ = response.send(wal.append_dead_letter(&record));
            }
            WalCommand::DeadLetterPurge(id, response) => {
                let _ = response.send(wal.purge_dead_letter(id));
            }
            WalCommand::ProducerSequence(record, response) => {
                let _ = response.send(wal.append_producer_sequence(&record));
            }
            WalCommand::GroupState(group, record, response) => {
                let _ = response.send(wal.append_group_state(&group, &record));
            }
            WalCommand::FlushDue(response) => {
                if sync_clock.sync_due() && !sync_queue.busy() {
                    dispatch_sync(&mut wal, &sync_queue, response);
                } else {
                    response.send(Ok(()));
                }
            }
            WalCommand::Flush(response) => {
                dispatch_sync(&mut wal, &sync_queue, response);
            }
            WalCommand::Checkpoint {
                messages,
                consumers,
                dead_letters,
                producer_sequences,
                groups,
                response,
            } => {
                let _ = response.send(wal.checkpoint(
                    messages,
                    consumers,
                    dead_letters,
                    producer_sequences,
                    groups,
                ));
            }
            WalCommand::Status {
                retained_message_count,
                consumer_count,
                response,
            } => {
                let _ = response.send(Ok(wal.status(retained_message_count, consumer_count)));
            }
        }
        // Rotation and checkpoints sync on this thread. Report them so the clock
        // does not call a periodic sync due right after one.
        sync_clock.record_sync(wal.last_sync_instant());
    }
}

/// Ask for an fsync of the active segment. The reply is sent once a sync that
/// covers this request has completed.
fn dispatch_sync(wal: &mut Wal, sync_queue: &fsync::SyncQueue, reply: Reply<()>) {
    match wal.begin_sync() {
        Ok(file) => sync_queue.request(file, reply),
        Err(error) => reply.send(Err(error)),
    }
}
