use super::files::*;
use super::*;

#[derive(Debug)]
pub(super) struct ReplayOutput {
    pub(super) replay: Replay,
    pub(super) active_segment_id: u64,
    pub(super) active_path: PathBuf,
    pub(super) active_bytes: u64,
    pub(super) sealed_segments: Vec<SegmentInfo>,
}

#[derive(Default)]
struct ReplayState {
    max_seq: u64,
    max_delivery_id: u64,
    messages: HashMap<u64, PublishRecord>,
    partition_appends: HashMap<u64, PartitionAppendRecord>,
    consumers: HashMap<String, ReplayedConsumer>,
    dead_letters: HashMap<u64, DeadLetterRecord>,
    producer_sequences: HashMap<(String, u64, u64), ProducerSequenceRecord>,
    groups: HashMap<String, crate::consumer_group::GroupRecord>,
}

pub(super) fn replay_dir(
    dir: &Path,
    encryption: Option<std::sync::Arc<crate::encryption::KeyRing>>,
) -> Result<ReplayOutput> {
    let started = Instant::now();
    remove_tmp_segments(dir)?;
    let mut truncations = 0;
    if segmented_paths(dir)?.is_empty() {
        migrate_legacy_if_present(dir, &mut truncations)?;
    }
    let mut segments = segmented_paths(dir)?;
    if segments.is_empty() {
        let path = segment_path(dir, 1);
        let mut file = create_segment(&path)?;
        file.flush()?;
        file.sync_data()?;
        fsync_dir(dir)?;
        segments.push(SegmentInfo {
            id: 1,
            bytes: SEGMENT_HEADER_LEN,
            path,
        });
    }

    let mut state = ReplayState::default();
    let highest_id = segments.last().map(|segment| segment.id).unwrap_or(1);
    for segment in &mut segments {
        replay_segment(
            segment,
            segment.id == highest_id,
            &mut state,
            &mut truncations,
            encryption.as_ref(),
        )?;
    }
    expire_in_flight(&mut state);
    cleanup_acked_messages(&mut state.messages, &state.consumers);

    let active = segments.pop().expect("at least one WAL segment");
    let replay = Replay {
        messages: state.messages,
        partition_appends: state.partition_appends,
        consumers: state.consumers,
        dead_letters: state.dead_letters,
        producer_sequences: state.producer_sequences,
        groups: state.groups,
        next_seq: state.max_seq + 1,
        next_delivery_id: state.max_delivery_id + 1,
        duration_ms: millis_since(started),
        truncations,
    };
    Ok(ReplayOutput {
        replay,
        active_segment_id: active.id,
        active_path: active.path,
        active_bytes: active.bytes,
        sealed_segments: segments,
    })
}

fn replay_segment(
    segment: &mut SegmentInfo,
    is_active: bool,
    state: &mut ReplayState,
    truncations: &mut u64,
    encryption: Option<&std::sync::Arc<crate::encryption::KeyRing>>,
) -> Result<()> {
    let mut file = OpenOptions::new()
        .read(true)
        .write(is_active)
        .open(&segment.path)
        .with_context(|| format!("opening WAL segment {}", segment.path.display()))?;
    let mut header = vec![0; SEGMENT_HEADER.len()];
    file.read_exact(&mut header)
        .with_context(|| format!("reading WAL segment header {}", segment.path.display()))?;
    crate::broker_ensure!(
        header == SEGMENT_HEADER,
        "WAL segment {} has unsupported format",
        segment.path.display()
    );

    let mut offset = SEGMENT_HEADER_LEN;
    loop {
        match read_record(&mut file) {
            Ok(Some((kind, body, bytes_read))) => {
                offset += bytes_read;
                let body = unprotect_body(kind, &body, encryption)?;
                apply_record(kind, &body, state)
                    .with_context(|| format!("replaying WAL segment {}", segment.path.display()))?;
            }
            Ok(None) => break,
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof && is_active => {
                file.set_len(offset)?;
                file.seek(SeekFrom::Start(offset))?;
                *truncations += 1;
                break;
            }
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => {
                return Err(BrokerError::with_source(
                    format!("truncated sealed WAL segment {}", segment.path.display()),
                    err,
                ));
            }
            Err(err) => {
                return Err(BrokerError::with_source(
                    format!("corrupt WAL segment {}", segment.path.display()),
                    err,
                ));
            }
        }
    }
    segment.bytes = offset;
    Ok(())
}

fn apply_record(kind: u8, body: &[u8], state: &mut ReplayState) -> Result<()> {
    match kind {
        KIND_PUBLISH => {
            let record = decode_publish(body)?;
            state.max_seq = state.max_seq.max(record.seq);
            for consumer in state.consumers.values_mut() {
                if consumer.cursors.is_none()
                    && subject::matches(&consumer.record.filter_subject, &record.subject)
                    && !consumer.acked.contains(&record.seq)
                {
                    consumer.pending.insert(record.seq);
                }
            }
            state.messages.insert(record.seq, record);
        }
        KIND_CONSUMER_UPSERT => {
            let record = decode_consumer_upsert(body)?;
            state
                .consumers
                .entry(record.consumer_id.clone())
                .and_modify(|consumer| consumer.record = record.clone())
                .or_insert_with(|| ReplayedConsumer {
                    record,
                    cursors: None,
                    pending: BTreeSet::new(),
                    pending_attempts: HashMap::new(),
                    in_flight: HashMap::new(),
                    acked: HashSet::new(),
                });
        }
        KIND_DELIVERY_ATTEMPT => {
            let attempt = decode_delivery_attempt(body)?;
            state.max_delivery_id = state.max_delivery_id.max(attempt.delivery_id);
            if let Some(consumer) = state.consumers.get_mut(&attempt.consumer_id) {
                if !consumer.acked.contains(&attempt.seq) {
                    consumer.pending.remove(&attempt.seq);
                    consumer.in_flight.insert(attempt.seq, attempt);
                }
            }
        }
        KIND_ACK => {
            let ack = decode_ack(body)?;
            state.max_delivery_id = state.max_delivery_id.max(ack.delivery_id);
            if let Some(consumer) = state.consumers.get_mut(&ack.consumer_id) {
                consumer.acked.insert(ack.seq);
                consumer.pending.remove(&ack.seq);
                consumer.in_flight.remove(&ack.seq);
            }
        }
        KIND_PARTITION_APPEND => {
            let record = decode_partition_append(body)?;
            state.max_seq = state.max_seq.max(record.seq);
            for consumer in state.consumers.values_mut() {
                if consumer.cursors.is_none()
                    && subject::matches(&consumer.record.filter_subject, &record.subject)
                    && !consumer.acked.contains(&record.seq)
                {
                    consumer.pending.insert(record.seq);
                }
            }
            state.partition_appends.insert(record.seq, record);
        }
        KIND_CONSUMER_CURSOR => {
            let record = decode_consumer_cursor(body)?;
            if let Some(consumer) = state.consumers.get_mut(&record.consumer_id) {
                consumer.cursors = Some(record.cursors);
            }
        }
        KIND_CONSUMER_CURSOR_DELTA => {
            let record = decode_consumer_cursor_delta(body)?;
            if let Some(consumer) = state.consumers.get_mut(&record.consumer_id) {
                let cursors = consumer.cursors.get_or_insert_with(Default::default);
                cursors.ack_window = record.ack_window;
                cursors.partitions.insert(
                    format!("{}:{}", record.cursor.stream, record.cursor.partition),
                    record.cursor,
                );
            }
        }
        KIND_CONSUMER_DELETE => {
            let record = decode_consumer_delete(body)?;
            state.consumers.remove(&record.consumer_id);
        }
        KIND_DEAD_LETTER => {
            let record = decode_dead_letter(body)?;
            state.dead_letters.insert(record.id, record);
        }
        KIND_DEAD_LETTER_PURGE => {
            let record = decode_dead_letter_purge(body)?;
            state.dead_letters.remove(&record.id);
        }
        KIND_PRODUCER_SEQUENCE => {
            let record = decode_producer_sequence(body)?;
            state.producer_sequences.insert(
                (record.producer_id.clone(), record.epoch, record.sequence),
                record,
            );
        }
        KIND_GROUP_STATE => {
            let (group, record) = decode_group_state(body)?;
            state.groups.insert(group, record);
        }
        _ => crate::broker_bail!("unknown WAL record kind {kind}"),
    }
    Ok(())
}

fn migrate_legacy_if_present(dir: &Path, truncations: &mut u64) -> Result<()> {
    let legacy = dir.join(WAL_FILE);
    if !legacy.exists() {
        return Ok(());
    }
    let mut state = ReplayState::default();
    replay_legacy_path(&legacy, &mut state, truncations)?;
    expire_in_flight(&mut state);
    cleanup_acked_messages(&mut state.messages, &state.consumers);

    let segment = segment_path(dir, 1);
    let tmp = tmp_segment_path(dir, 1);
    {
        let mut file = create_segment(&tmp)?;
        write_compact_state(
            &mut file,
            state.messages.into_values(),
            state.consumers.into_values(),
            None,
        )?;
        file.flush()?;
        file.sync_data()?;
    }
    std::fs::rename(&tmp, &segment)
        .with_context(|| format!("renaming migrated WAL segment {}", segment.display()))?;
    std::fs::rename(&legacy, dir.join(LEGACY_WAL_FILE))
        .with_context(|| format!("renaming legacy WAL {}", legacy.display()))?;
    fsync_dir(dir)?;
    Ok(())
}

fn replay_legacy_path(path: &Path, state: &mut ReplayState, truncations: &mut u64) -> Result<()> {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .with_context(|| format!("opening legacy WAL {}", path.display()))?;
    let mut offset = 0;
    loop {
        match read_record(&mut file) {
            Ok(Some((kind, body, bytes_read))) => {
                offset += bytes_read;
                apply_record(kind, &body, state)
                    .with_context(|| format!("replaying legacy WAL {}", path.display()))?;
            }
            Ok(None) => break,
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => {
                file.set_len(offset)?;
                *truncations += 1;
                break;
            }
            Err(err) => {
                return Err(BrokerError::with_source(
                    format!("corrupt legacy WAL {}", path.display()),
                    err,
                ));
            }
        }
    }
    Ok(())
}

fn expire_in_flight(state: &mut ReplayState) {
    for consumer in state.consumers.values_mut() {
        let expired: Vec<_> = consumer.in_flight.keys().copied().collect();
        for seq in expired {
            let attempt = consumer.in_flight.remove(&seq);
            if let Some(attempt) = attempt {
                consumer
                    .pending_attempts
                    .insert(seq, attempt.attempt.saturating_add(1));
            }
            if consumer.cursors.is_none()
                && !consumer.acked.contains(&seq)
                && (state.messages.contains_key(&seq) || state.partition_appends.contains_key(&seq))
            {
                consumer.pending.insert(seq);
            }
        }
    }
}

pub(super) fn cleanup_acked_messages(
    messages: &mut HashMap<u64, PublishRecord>,
    consumers: &HashMap<String, ReplayedConsumer>,
) {
    let removable = messages
        .keys()
        .copied()
        .filter(|seq| {
            if messages
                .get(seq)
                .is_some_and(|message| message.stream.is_some())
            {
                return false;
            }
            let mut interested = false;
            for consumer in consumers.values() {
                if consumer.pending.contains(seq)
                    || consumer.in_flight.contains_key(seq)
                    || consumer.acked.contains(seq)
                {
                    interested = true;
                    if !consumer.acked.contains(seq) {
                        return false;
                    }
                }
            }
            interested
        })
        .collect::<Vec<_>>();
    for seq in removable {
        messages.remove(&seq);
    }
}
