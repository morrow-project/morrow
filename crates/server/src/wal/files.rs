use super::*;

pub(super) fn segment_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:020}.{SEGMENT_EXTENSION}"))
}

pub(super) fn tmp_segment_path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("{id:020}.{SEGMENT_TMP_EXTENSION}"))
}

pub(super) fn create_segment(path: &Path) -> Result<File> {
    let mut file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .append(true)
        .open(path)
        .with_context(|| format!("creating WAL segment {}", path.display()))?;
    file.write_all(SEGMENT_HEADER)?;
    Ok(file)
}

pub(super) fn write_compact_state(
    file: &mut File,
    messages: impl IntoIterator<Item = PublishRecord>,
    consumers: impl IntoIterator<Item = ReplayedConsumer>,
    encryption: Option<&Arc<crate::encryption::KeyRing>>,
) -> Result<u64> {
    let mut bytes = 0;
    for consumer in consumers {
        let body = consumer_upsert_body(&consumer.record)?;
        bytes += write_protected_record_to(file, KIND_CONSUMER_UPSERT, &body, encryption)?;
        let consumer_id = consumer.record.consumer_id.clone();
        if let Some(cursors) = consumer.cursors {
            let body = consumer_cursor_body(&ConsumerCursorRecord {
                consumer_id: consumer_id.clone(),
                cursors,
            })?;
            bytes += write_protected_record_to(file, KIND_CONSUMER_CURSOR, &body, encryption)?;
        }
        for acked in consumer.acked {
            let body = ack_body(&AckRecord {
                seq: acked,
                consumer_id: consumer_id.clone(),
                delivery_id: 0,
            })?;
            bytes += write_protected_record_to(file, KIND_ACK, &body, encryption)?;
        }
        for pending in consumer.pending {
            let body = delivery_attempt_body(&DeliveryAttemptRecord {
                seq: pending,
                consumer_id: consumer_id.clone(),
                delivery_id: 0,
                deadline_ms: 0,
                attempt: 0,
                retry_waiting: false,
            })?;
            bytes += write_protected_record_to(file, KIND_DELIVERY_ATTEMPT, &body, encryption)?;
        }
        for (seq, next_attempt) in consumer.pending_attempts {
            let body = delivery_attempt_body(&DeliveryAttemptRecord {
                seq,
                consumer_id: consumer_id.clone(),
                delivery_id: 0,
                deadline_ms: 0,
                attempt: next_attempt.saturating_sub(1),
                retry_waiting: false,
            })?;
            bytes += write_protected_record_to(file, KIND_DELIVERY_ATTEMPT, &body, encryption)?;
        }
        for attempt in consumer.in_flight.into_values() {
            let body = delivery_attempt_body(&attempt)?;
            bytes += write_protected_record_to(file, KIND_DELIVERY_ATTEMPT, &body, encryption)?;
        }
    }
    for message in messages {
        let (kind, body) = match (message.stream.as_deref(), message.partition, message.offset) {
            (Some(stream), Some(partition), Some(offset)) => (
                KIND_PARTITION_APPEND,
                partition_append_body(&PartitionAppendRecord {
                    seq: message.seq,
                    stream: stream.to_string(),
                    partition,
                    offset,
                    subject: message.subject,
                })?,
            ),
            _ => (KIND_PUBLISH, publish_body(&message)?),
        };
        bytes += write_protected_record_to(file, kind, &body, encryption)?;
    }
    Ok(bytes)
}

pub(super) fn segmented_paths(dir: &Path) -> Result<Vec<SegmentInfo>> {
    let mut segments = Vec::new();
    for entry in
        std::fs::read_dir(dir).with_context(|| format!("reading WAL dir {}", dir.display()))?
    {
        let entry = entry?;
        let path = entry.path();
        if path.extension().and_then(|value| value.to_str()) != Some(SEGMENT_EXTENSION) {
            continue;
        }
        let Some(stem) = path.file_stem().and_then(|value| value.to_str()) else {
            continue;
        };
        if stem.len() != 20 || !stem.chars().all(|ch| ch.is_ascii_digit()) {
            continue;
        }
        let id = stem
            .parse()
            .with_context(|| format!("parsing WAL segment id {}", path.display()))?;
        let bytes = path.metadata()?.len();
        segments.push(SegmentInfo { id, path, bytes });
    }
    segments.sort_by_key(|segment| segment.id);
    for pair in segments.windows(2) {
        crate::broker_ensure!(pair[0].id != pair[1].id, "duplicate WAL segment id");
    }
    Ok(segments)
}

pub(super) fn remove_tmp_segments(dir: &Path) -> Result<()> {
    for entry in
        std::fs::read_dir(dir).with_context(|| format!("reading WAL dir {}", dir.display()))?
    {
        let entry = entry?;
        let path = entry.path();
        if path
            .file_name()
            .and_then(|value| value.to_str())
            .is_some_and(|name| name.ends_with(".wal.tmp"))
        {
            std::fs::remove_file(&path)
                .with_context(|| format!("removing temporary WAL segment {}", path.display()))?;
        }
    }
    Ok(())
}

pub(super) fn fsync_dir(dir: &Path) -> Result<()> {
    crate::storage::sync_dir(dir).with_context(|| format!("syncing WAL dir {}", dir.display()))
}

pub(super) fn millis_since(started: Instant) -> u64 {
    started.elapsed().as_millis().try_into().unwrap_or(u64::MAX)
}

pub(super) fn delete_segments(segments: &[SegmentInfo]) -> Result<u64> {
    let mut deleted = 0;
    for segment in segments {
        if segment.path.exists() {
            std::fs::remove_file(&segment.path)
                .with_context(|| format!("removing WAL segment {}", segment.path.display()))?;
            deleted += 1;
        }
    }
    Ok(deleted)
}
