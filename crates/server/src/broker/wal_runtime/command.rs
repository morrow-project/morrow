use super::super::*;
use crate::wal::GroupStateRecord;
use std::sync::mpsc;

/// Where a WAL command's outcome is delivered.
///
/// A blocking caller waits on a std channel. An async caller awaits a oneshot
/// and holds no thread while the WAL works on its command.
pub(in crate::broker) enum Reply<T> {
    Blocking(mpsc::Sender<Result<T>>),
    Async(tokio::sync::oneshot::Sender<Result<T>>),
}

impl<T> Reply<T> {
    pub(in crate::broker) fn send(self, outcome: Result<T>) {
        match self {
            Self::Blocking(sender) => {
                let _ = sender.send(outcome);
            }
            Self::Async(sender) => {
                let _ = sender.send(outcome);
            }
        }
    }
}

pub(in crate::broker) enum WalCommand {
    PartitionAppend(PartitionAppendRecord, Reply<()>),
    PartitionAppendBatch(Vec<PartitionAppendRecord>, Reply<()>),
    ConsumerUpsert(ConsumerRecord, Reply<()>),
    ConsumerCursor(ConsumerCursorRecord, Reply<()>),
    ConsumerCursorDelta(ConsumerCursorDeltaRecord, Reply<()>),
    ConsumerDelete(String, Reply<()>),
    DeliveryAttempt {
        seq: u64,
        consumer_id: String,
        deadline_ms: u64,
        attempt: u32,
        response: Reply<DeliveryAttemptRecord>,
    },
    DeliveryLease(DeliveryAttemptRecord, Reply<()>),
    DeliveryBatch {
        entries: Vec<DeliveryBatchEntry>,
        response: Reply<Vec<DeliveryAttemptRecord>>,
    },
    Ack {
        seq: u64,
        consumer_id: String,
        delivery_id: u64,
        response: Reply<()>,
    },
    DeadLetter(DeadLetterRecord, Reply<()>),
    DeadLetterPurge(u64, Reply<()>),
    ProducerSequence(ProducerSequenceRecord, Reply<()>),
    GroupState(String, crate::consumer_group::GroupRecord, Reply<()>),
    FlushDue(Reply<()>),
    Flush(Reply<()>),
    Checkpoint {
        messages: Vec<PublishRecord>,
        consumers: Vec<ReplayedConsumer>,
        dead_letters: Vec<DeadLetterRecord>,
        producer_sequences: Vec<ProducerSequenceRecord>,
        groups: Vec<GroupStateRecord>,
        response: Reply<()>,
    },
    Status {
        retained_message_count: usize,
        consumer_count: usize,
        response: Reply<WalStatus>,
    },
}

pub(in crate::broker) struct DeliveryBatchEntry {
    pub(in crate::broker) seq: u64,
    pub(in crate::broker) consumer_id: String,
    pub(in crate::broker) deadline_ms: u64,
    pub(in crate::broker) attempt: u32,
    pub(in crate::broker) cursors: ConsumerCursorRecord,
}
