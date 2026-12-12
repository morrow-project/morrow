use super::*;

impl Wal {
    pub(crate) fn next_publish_seq(&self) -> u64 {
        self.next_seq
    }

    pub fn reserve_publish_seq(&mut self) -> u64 {
        let seq = self.next_seq;
        self.next_seq = self.next_seq.saturating_add(1);
        seq
    }

    pub fn observe_publish_seq(&mut self, seq: u64) {
        self.next_seq = self.next_seq.max(seq.saturating_add(1));
    }

    pub(crate) fn namespace_delivery_ids(&mut self, node_id: u64) {
        let floor = (node_id << 48).saturating_add(1);
        self.next_delivery_id = self.next_delivery_id.max(floor);
    }

    pub fn open(
        dir: impl AsRef<Path>,
        fsync_interval: Duration,
        segment_bytes: u64,
    ) -> Result<(Self, Replay)> {
        Self::open_with_encryption(dir, fsync_interval, segment_bytes, None)
    }

    pub fn open_with_encryption(
        dir: impl AsRef<Path>,
        fsync_interval: Duration,
        segment_bytes: u64,
        encryption: Option<Arc<crate::encryption::KeyRing>>,
    ) -> Result<(Self, Replay)> {
        let dir = dir.as_ref();
        crate::broker_ensure!(
            segment_bytes > 0,
            "WAL segment size must be greater than zero"
        );
        std::fs::create_dir_all(dir)
            .with_context(|| format!("creating WAL directory {}", dir.display()))?;
        let output = replay_dir(dir, encryption.clone())?;
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(&output.active_path)
            .with_context(|| format!("opening WAL segment {}", output.active_path.display()))?;
        let mut metrics = WalMetrics {
            last_replay_duration_ms: output.replay.duration_ms,
            truncations: output.replay.truncations,
            ..WalMetrics::default()
        };
        if output.replay.truncations > 0 {
            metrics.truncations = output.replay.truncations;
        }
        let wal = Self {
            file,
            dir: dir.to_path_buf(),
            active_segment_id: output.active_segment_id,
            active_path: output.active_path,
            active_bytes: output.active_bytes,
            sealed_segments: output.sealed_segments,
            segment_bytes,
            next_seq: output.replay.next_seq,
            next_delivery_id: output.replay.next_delivery_id,
            fsync_interval,
            last_sync: Instant::now(),
            metrics,
            encryption,
        };
        Ok((wal, output.replay))
    }
}
