use super::*;

const COMPACT_AFTER_RECORDS: u64 = 1_024;
const COMPACT_AFTER_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Clone)]
pub struct LogStore {
    path: PathBuf,
    inner: Arc<Mutex<LogStoreData>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub(super) struct LogStoreData {
    pub(super) vote: Option<BrokerVote>,
    pub(super) committed: Option<BrokerLogId>,
    pub(super) last_purged_log_id: Option<BrokerLogId>,
    pub(super) logs: BTreeMap<u64, BrokerEntry>,
    #[serde(skip)]
    pub(super) journal_records: u64,
    #[serde(skip)]
    pub(super) journal_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum LogRecord {
    Checkpoint(LogStoreData),
    Vote(BrokerVote),
    Committed(Option<BrokerLogId>),
    Append(Vec<BrokerEntry>),
    /// Written by openraft-0.9: removes the entries at and after this id.
    Truncate(BrokerLogId),
    Purge(BrokerLogId),
    /// Written by openraft-0.10 (`truncate_after`): keeps the entries through this id, and
    /// clears the log when the id is `None`. Appended last so older journals still decode.
    TruncateAfter(Option<BrokerLogId>),
}

impl LogStore {
    pub fn open(path: PathBuf, legacy_path: PathBuf) -> Result<Self> {
        migrate_legacy_json::<LogStoreData, LogRecord>(&legacy_path, &path, |data| {
            vec![LogRecord::Checkpoint(data)]
        })?;
        let records = read_journal::<LogRecord>(&path)?;
        let journal_bytes = path.metadata().map(|meta| meta.len()).unwrap_or_default();
        let journal_records = records.len() as u64;
        let mut data = LogStoreData::default();
        for record in records {
            apply_record(&mut data, record);
        }
        data.journal_bytes = journal_bytes;
        data.journal_records = journal_records;
        Ok(Self {
            path,
            inner: Arc::new(Mutex::new(data)),
        })
    }

    fn commit_record(&self, data: &mut LogStoreData, record: LogRecord) -> io::Result<()> {
        let bytes = append_journal(&self.path, &record)?;
        data.journal_bytes = data.journal_bytes.saturating_add(bytes);
        data.journal_records = data.journal_records.saturating_add(1);
        apply_record(data, record);
        if data.journal_records >= COMPACT_AFTER_RECORDS
            || data.journal_bytes >= COMPACT_AFTER_BYTES
        {
            let checkpoint = LogRecord::Checkpoint(data.clone());
            rewrite_journal(&self.path, &[checkpoint])?;
            data.journal_bytes = self.path.metadata()?.len();
            data.journal_records = 1;
        }
        Ok(())
    }

    /// Runs a journal operation on the blocking pool. openraft-0.10 storage methods return
    /// `io::Error`, so the operation label is folded into the message for diagnostics.
    async fn run_io<T>(
        &self,
        label: &'static str,
        operation: impl FnOnce(LogStore) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T>
    where
        T: Send + 'static,
    {
        let store = self.clone();
        tokio::task::spawn_blocking(move || operation(store))
            .await
            .map_err(|err| io::Error::other(format!("Raft log {label} worker failed: {err}")))?
            .map_err(|err| io::Error::new(err.kind(), format!("Raft log {label}: {err}")))
    }
}

fn apply_record(data: &mut LogStoreData, record: LogRecord) {
    match record {
        LogRecord::Checkpoint(checkpoint) => *data = checkpoint,
        LogRecord::Vote(vote) => data.vote = Some(vote),
        LogRecord::Committed(committed) => data.committed = committed,
        LogRecord::Append(entries) => {
            for entry in entries {
                data.logs.insert(entry.log_id.index, entry);
            }
        }
        LogRecord::Truncate(log_id) => {
            data.logs.split_off(&log_id.index);
        }
        LogRecord::TruncateAfter(Some(log_id)) => {
            data.logs.split_off(&log_id.index.saturating_add(1));
        }
        LogRecord::TruncateAfter(None) => data.logs.clear(),
        LogRecord::Purge(log_id) => {
            data.logs = data.logs.split_off(&log_id.index.saturating_add(1));
            data.last_purged_log_id = Some(log_id);
        }
    }
}

impl RaftLogReader<BrokerRaftConfig> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + fmt::Debug + Send>(
        &mut self,
        range: RB,
    ) -> io::Result<Vec<BrokerEntry>> {
        let data = self.inner.lock().unwrap();
        Ok(data
            .logs
            .range(range)
            .map(|(_, entry)| entry.clone())
            .collect())
    }

    async fn read_vote(&mut self) -> io::Result<Option<BrokerVote>> {
        Ok(self.inner.lock().unwrap().vote.clone())
    }
}

impl RaftLogStorage<BrokerRaftConfig> for LogStore {
    type LogReader = LogStore;

    async fn get_log_state(&mut self) -> io::Result<LogState<BrokerRaftConfig>> {
        let data = self.inner.lock().unwrap();
        let last_log_id = data
            .logs
            .values()
            .next_back()
            .map(|entry| entry.log_id.clone())
            .or_else(|| data.last_purged_log_id.clone());
        Ok(LogState {
            last_purged_log_id: data.last_purged_log_id.clone(),
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &BrokerVote) -> io::Result<()> {
        let vote = vote.clone();
        self.run_io("vote write", move |store| {
            let mut data = store.inner.lock().unwrap();
            store.commit_record(&mut data, LogRecord::Vote(vote))
        })
        .await
    }

    async fn save_committed(&mut self, committed: Option<BrokerLogId>) -> io::Result<()> {
        self.run_io("committed write", move |store| {
            let mut data = store.inner.lock().unwrap();
            store.commit_record(&mut data, LogRecord::Committed(committed))
        })
        .await
    }

    async fn read_committed(&mut self) -> io::Result<Option<BrokerLogId>> {
        Ok(self.inner.lock().unwrap().committed.clone())
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<BrokerRaftConfig>,
    ) -> io::Result<()>
    where
        I: IntoIterator<Item = BrokerEntry> + Send,
        I::IntoIter: Send,
    {
        let entries = entries.into_iter().collect::<Vec<_>>();
        let result = self
            .run_io("append", move |store| {
                let mut data = store.inner.lock().unwrap();
                store.commit_record(&mut data, LogRecord::Append(entries))
            })
            .await;
        match &result {
            Ok(()) => callback.io_completed(Ok(())),
            Err(err) => callback.io_completed(Err(io::Error::new(err.kind(), err.to_string()))),
        }
        result
    }

    async fn truncate_after(&mut self, last_log_id: Option<BrokerLogId>) -> io::Result<()> {
        self.run_io("truncate", move |store| {
            let mut data = store.inner.lock().unwrap();
            store.commit_record(&mut data, LogRecord::TruncateAfter(last_log_id))
        })
        .await
    }

    async fn purge(&mut self, log_id: BrokerLogId) -> io::Result<()> {
        self.run_io("purge", move |store| {
            let mut data = store.inner.lock().unwrap();
            store.commit_record(&mut data, LogRecord::Purge(log_id))
        })
        .await
    }
}
