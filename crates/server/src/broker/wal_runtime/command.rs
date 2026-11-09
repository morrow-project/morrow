use super::super::*;
use crate::wal::GroupStateRecord;
use std::sync::mpsc;

pub(in crate::broker) enum WalCommand {
    PartitionAppend(PartitionAppendRecord, mpsc::Sender<Result<()>>),
    PartitionAppendBatch(Vec<PartitionAppendRecord>, mpsc::Sender<Result<()>>),
    ConsumerUpsert(ConsumerRecord, mpsc::Sender<Result<()>>),
    ConsumerCursor(ConsumerCursorRecord, mpsc::Sender<Result<()>>),
    ConsumerCursorDelta(ConsumerCursorDeltaRecord, mpsc::Sender<Result<()>>),
    ConsumerDelete(String, mpsc::Sender<Result<()>>),
    DeliveryAttempt {
        seq: u64,
        consumer_id: String,
        deadline_ms: u64,
        attempt: u32,
        response: mpsc::Sender<Result<DeliveryAttemptRecord>>,
    },
    DeliveryLease(DeliveryAttemptRecord, mpsc::Sender<Result<()>>),
    DeliveryBatch {
        entries: Vec<DeliveryBatchEntry>,
        response: mpsc::Sender<Result<Vec<DeliveryAttemptRecord>>>,
    },
    Ack {
        seq: u64,
        consumer_id: String,
        delivery_id: u64,
        response: mpsc::Sender<Result<()>>,
    },
    DeadLetter(DeadLetterRecord, mpsc::Sender<Result<()>>),
    DeadLetterPurge(u64, mpsc::Sender<Result<()>>),
    ProducerSequence(ProducerSequenceRecord, mpsc::Sender<Result<()>>),
    GroupState(
        String,
        crate::consumer_group::GroupRecord,
        mpsc::Sender<Result<()>>,
    ),
    FlushDue(mpsc::Sender<Result<()>>),
    Flush(mpsc::Sender<Result<()>>),
    Checkpoint {
        messages: Vec<PublishRecord>,
        consumers: Vec<ReplayedConsumer>,
        dead_letters: Vec<DeadLetterRecord>,
        producer_sequences: Vec<ProducerSequenceRecord>,
        groups: Vec<GroupStateRecord>,
        response: mpsc::Sender<Result<()>>,
    },
    Status {
        retained_message_count: usize,
        consumer_count: usize,
        response: mpsc::Sender<Result<WalStatus>>,
    },
}

pub(in crate::broker) struct DeliveryBatchEntry {
    pub(in crate::broker) seq: u64,
    pub(in crate::broker) consumer_id: String,
    pub(in crate::broker) deadline_ms: u64,
    pub(in crate::broker) attempt: u32,
    pub(in crate::broker) cursors: ConsumerCursorRecord,
}
