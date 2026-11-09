use super::wal_runtime::WalCommand;
use super::*;
use std::sync::OnceLock;
use std::sync::mpsc::{self, RecvTimeoutError, TryRecvError};
use std::time::{Duration, Instant};

pub(super) const MAX_PARTITION_APPEND_BATCH_RECORDS: usize = 256;
pub(super) const MAX_PARTITION_APPEND_BATCH_BYTES: usize = 8 * 1024 * 1024;
const MAX_PARTITION_APPEND_BATCH_DELAY_MS: u64 = 100;
const PARTITION_APPEND_BATCH_DELAY_ENV: &str = "MORROW_WAL_PARTITION_APPEND_BATCH_DELAY_MS";

/// Partition appends collected by the WAL worker for one physical write.
pub(super) struct PartitionAppendBatch {
    pub(super) records: Vec<PartitionAppendRecord>,
    pub(super) responses: Vec<mpsc::Sender<Result<()>>>,
    /// First queued command that did not join the batch. The worker handles it next.
    pub(super) pending: Option<WalCommand>,
}

/// Collect compatible partition appends behind `first`.
///
/// By default the worker only takes commands that are already queued, so an
/// idle WAL never delays a lone append. A non-zero
/// `MORROW_WAL_PARTITION_APPEND_BATCH_DELAY_MS` opts into a bounded wait for
/// more records.
pub(super) fn collect_partition_append_batch(
    record: PartitionAppendRecord,
    response: mpsc::Sender<Result<()>>,
    receiver: &mpsc::Receiver<WalCommand>,
) -> PartitionAppendBatch {
    let partition = (record.stream.clone(), record.partition);
    let mut estimated_bytes = partition_append_estimated_bytes(&record);
    let mut batch = PartitionAppendBatch {
        records: vec![record],
        responses: vec![response],
        pending: None,
    };
    let delay = partition_append_batch_delay();
    let deadline = Instant::now() + delay;
    while batch.records.len() < MAX_PARTITION_APPEND_BATCH_RECORDS {
        let next = if delay.is_zero() {
            match receiver.try_recv() {
                Ok(command) => command,
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
            }
        } else {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            match receiver.recv_timeout(remaining) {
                Ok(command) => command,
                Err(RecvTimeoutError::Timeout | RecvTimeoutError::Disconnected) => break,
            }
        };
        match next {
            WalCommand::PartitionAppend(record, response)
                if (record.stream.clone(), record.partition) == partition =>
            {
                let record_bytes = partition_append_estimated_bytes(&record);
                if estimated_bytes.saturating_add(record_bytes) > MAX_PARTITION_APPEND_BATCH_BYTES {
                    batch.pending = Some(WalCommand::PartitionAppend(record, response));
                    break;
                }
                estimated_bytes = estimated_bytes.saturating_add(record_bytes);
                batch.records.push(record);
                batch.responses.push(response);
            }
            other => {
                batch.pending = Some(other);
                break;
            }
        }
    }
    batch
}

pub(super) fn partition_append_batch_delay() -> Duration {
    static DELAY: OnceLock<Duration> = OnceLock::new();
    *DELAY.get_or_init(|| {
        let millis = std::env::var(PARTITION_APPEND_BATCH_DELAY_ENV)
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(0)
            .min(MAX_PARTITION_APPEND_BATCH_DELAY_MS);
        Duration::from_millis(millis)
    })
}

pub(super) fn partition_append_estimated_bytes(record: &PartitionAppendRecord) -> usize {
    record.stream.len() + record.subject.len() + std::mem::size_of::<u64>() * 2
}
