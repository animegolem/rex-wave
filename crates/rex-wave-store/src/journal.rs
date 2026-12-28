use crate::hook_sql::{CommitHook, InitContext, TxContext};
use crate::mail_fts::{
    MailFtsMatch, backfill_mail_fts_tx, index_mail_envelope, search_mail_conn,
    set_mail_fts_watermark,
};
use crate::{Appended, JOURNAL_SCHEMA_VERSION, StoreError};
use rex_wave_api::{Envelope, Event, IdemKey, Principal, Seq, StreamId, UnixMs};
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::HashSet;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS entries(
  stream TEXT NOT NULL,
  seq    INTEGER NOT NULL,
  at     INTEGER NOT NULL,
  by     TEXT NOT NULL,
  idem   TEXT,
  batch  INTEGER NOT NULL,
  event  TEXT NOT NULL,
  PRIMARY KEY(stream, seq),
  UNIQUE(stream, idem)
) STRICT;
CREATE TABLE IF NOT EXISTS mail_fts_state(
  id       INTEGER PRIMARY KEY CHECK (id = 1),
  last_seq INTEGER NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS mail_fts_meta(
  seq        INTEGER PRIMARY KEY,
  sha256     TEXT NOT NULL UNIQUE,
  from_seat  TEXT NOT NULL,
  recipients TEXT NOT NULL,
  subject    TEXT NOT NULL,
  path       TEXT NOT NULL,
  created_at INTEGER NOT NULL
) STRICT;
CREATE VIRTUAL TABLE IF NOT EXISTS mail_fts USING fts5(
  sha256 UNINDEXED,
  msg_id,
  from_seat,
  recipients,
  subject,
  topic,
  body,
  path,
  tokenize = 'porter unicode61'
);
";

struct Inner {
    conn: Mutex<Connection>,
    claimed: Mutex<HashSet<String>>,
    hook: Option<Arc<dyn CommitHook>>,
}

impl Inner {
    fn conn(&self) -> MutexGuard<'_, Connection> {
        self.conn
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
    fn claimed(&self) -> MutexGuard<'_, HashSet<String>> {
        self.claimed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// The SQLite (WAL) journal. Cheap to clone; clones share one connection.
#[derive(Clone)]
pub struct Journal {
    inner: Arc<Inner>,
}

fn key(stream: &StreamId) -> String {
    serde_json::to_string(stream).expect("stream ids serialize")
}

pub(crate) fn read_rows(
    conn: &Connection,
    stream: &StreamId,
    after: Seq,
    upto: Option<Seq>,
    limit: usize,
) -> Result<Vec<Envelope>, StoreError> {
    let mut stmt = conn.prepare_cached(
        "SELECT seq, at, by, event FROM entries WHERE stream = ?1 AND seq > ?2 AND seq <= ?3 ORDER BY seq LIMIT ?4",
    )?;
    let after_i64 = i64::try_from(after.0).unwrap_or(i64::MAX);
    let upto_i64 = upto.map_or(i64::MAX, |s| i64::try_from(s.0).unwrap_or(i64::MAX));
    let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
    let rows = stmt.query_map(params![key(stream), after_i64, upto_i64, limit_i64], |r| {
        Ok((
            r.get::<_, i64>(0)?,
            r.get::<_, i64>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, String>(3)?,
        ))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let (seq, at, by, event) = row?;
        out.push(Envelope {
            stream: stream.clone(),
            seq: Seq(seq as u64),
            at: UnixMs(at as u64),
            by: serde_json::from_str(&by)?,
            event: serde_json::from_str(&event)?,
        });
    }
    Ok(out)
}

pub(crate) fn head_of(conn: &Connection, stream: &StreamId) -> Result<Seq, StoreError> {
    let max: Option<i64> = conn.query_row(
        "SELECT max(seq) FROM entries WHERE stream = ?1",
        params![key(stream)],
        |r| r.get(0),
    )?;
    Ok(Seq(max.unwrap_or(0).max(0) as u64))
}

fn find_idem(
    conn: &Connection,
    stream: &StreamId,
    idem: &IdemKey,
) -> Result<Option<Vec<Envelope>>, StoreError> {
    let first: Option<(i64, i64)> = conn
        .query_row(
            "SELECT seq, batch FROM entries WHERE stream = ?1 AND idem = ?2",
            params![key(stream), idem.as_str()],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((seq, batch)) = first else {
        return Ok(None);
    };
    if seq <= 0 || batch <= 0 {
        return Err(StoreError::Backend(format!(
            "corrupt idempotency metadata on {stream:?}: seq={seq}, batch={batch}"
        )));
    }
    let first_seq = seq as u64;
    let batch_u64 = batch as u64;
    let last_seq = first_seq
        .checked_add(batch_u64 - 1)
        .ok_or_else(|| StoreError::Backend("idempotency batch seq overflow".into()))?;
    let batch_len = usize::try_from(batch_u64)
        .map_err(|_| StoreError::Backend("idempotency batch size exceeds usize".into()))?;
    Ok(Some(read_rows(
        conn,
        stream,
        Seq(first_seq - 1),
        Some(Seq(last_seq)),
        batch_len,
    )?))
}

impl Journal {
    /// Open (creating if needed) the journal at `path` in WAL mode.
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        Self::open_with_hook(path, None)
    }

    /// Open the journal at `path` in WAL mode with an optional [`CommitHook`].
    pub fn open_with_hook(
        path: &Path,
        hook: Option<Arc<dyn CommitHook>>,
    ) -> Result<Self, StoreError> {
        let conn = Connection::open(path)?;
        let mode: String = conn.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        if !mode.eq_ignore_ascii_case("wal") {
            return Err(StoreError::Backend(format!(
                "journal_mode is {mode}, want wal"
            )));
        }
        conn.execute_batch("PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000;")?;
        Self::init(conn, hook)
    }

    /// In-memory journal for tests and embedded demos.
    pub fn in_memory() -> Result<Self, StoreError> {
        Self::in_memory_with_hook(None)
    }

    /// In-memory journal with an optional [`CommitHook`].
    pub fn in_memory_with_hook(hook: Option<Arc<dyn CommitHook>>) -> Result<Self, StoreError> {
        Self::init(Connection::open_in_memory()?, hook)
    }

    fn init(mut conn: Connection, hook: Option<Arc<dyn CommitHook>>) -> Result<Self, StoreError> {
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let raw_ver: i64 = tx.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        let found = u32::try_from(raw_ver)
            .map_err(|_| StoreError::Backend(format!("negative SQLite user_version: {raw_ver}")))?;
        if found > JOURNAL_SCHEMA_VERSION {
            return Err(StoreError::UnsupportedSchemaVersion {
                found,
                max_supported: JOURNAL_SCHEMA_VERSION,
            });
        }
        let existing_fts_sql: Option<String> = tx
            .query_row(
                "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'mail_fts'",
                [],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(ref ddl) = existing_fts_sql
            && (!ddl.contains("msg_id") || !ddl.contains("topic"))
        {
            tx.execute_batch(
                "DROP TABLE IF EXISTS mail_fts;
                 DELETE FROM mail_fts_meta;
                 DELETE FROM mail_fts_state;",
            )?;
        }
        tx.execute_batch(SCHEMA)?;
        if found < JOURNAL_SCHEMA_VERSION {
            tx.pragma_update(None, "user_version", JOURNAL_SCHEMA_VERSION)?;
        }
        backfill_mail_fts_tx(&tx)?;
        if let Some(ref h) = hook {
            let mut init_ctx = InitContext { conn: &tx };
            h.on_init(&mut init_ctx)?;
        }
        tx.commit()?;
        Ok(Journal {
            inner: Arc::new(Inner {
                conn: Mutex::new(conn),
                claimed: Mutex::new(HashSet::new()),
                hook,
            }),
        })
    }

    /// Current SQLite `PRAGMA user_version` recorded in this journal.
    pub fn schema_version(&self) -> Result<u32, StoreError> {
        let raw: i64 = self
            .inner
            .conn()
            .query_row("PRAGMA user_version", [], |r| r.get(0))?;
        u32::try_from(raw)
            .map_err(|_| StoreError::Backend(format!("negative SQLite user_version: {raw}")))
    }

    /// The unique writer for `stream`. Fails while another one is alive.
    pub fn claim(&self, stream: StreamId) -> Result<StreamWriter, StoreError> {
        let k = key(&stream);
        if !self.inner.claimed().insert(k.clone()) {
            return Err(StoreError::AlreadyClaimed(stream));
        }
        let mut writer = StreamWriter {
            stream,
            key: k,
            head: Seq::ORIGIN,
            inner: self.inner.clone(),
        };
        writer.head = head_of(&self.inner.conn(), &writer.stream)?;
        Ok(writer)
    }

    /// Entries with `seq > after`, ascending, at most `limit`.
    pub fn read(
        &self,
        stream: &StreamId,
        after: Seq,
        limit: usize,
    ) -> Result<Vec<Envelope>, StoreError> {
        read_rows(&self.inner.conn(), stream, after, None, limit)
    }

    /// Current head of a stream (`Seq::ORIGIN` if empty).
    pub fn head(&self, stream: &StreamId) -> Result<Seq, StoreError> {
        head_of(&self.inner.conn(), stream)
    }

    /// Current heads of `streams` read from a single consistent SQLite snapshot
    /// (`Seq::ORIGIN` for any empty stream), without scanning unrelated streams.
    pub fn heads(&self, streams: &[StreamId]) -> Result<Vec<(StreamId, Seq)>, StoreError> {
        if streams.is_empty() {
            return Ok(Vec::new());
        }
        let mut conn = self.inner.conn();
        let tx = conn.transaction()?;
        let mut out = Vec::with_capacity(streams.len());
        {
            let mut stmt = tx.prepare_cached("SELECT max(seq) FROM entries WHERE stream = ?1")?;
            for s in streams {
                let max: Option<i64> = stmt.query_row(params![key(s)], |r| r.get(0))?;
                out.push((s.clone(), Seq(max.unwrap_or(0).max(0) as u64)));
            }
        }
        Ok(out)
    }

    /// Every stream with at least one entry, with its head.
    pub fn streams(&self) -> Result<Vec<(StreamId, Seq)>, StoreError> {
        let conn = self.inner.conn();
        let mut stmt = conn.prepare_cached(
            "SELECT stream, max(seq) FROM entries GROUP BY stream ORDER BY stream",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))?;
        let mut out = Vec::new();
        for row in rows {
            let (stream, head) = row?;
            out.push((serde_json::from_str(&stream)?, Seq(head.max(0) as u64)));
        }
        Ok(out)
    }

    /// Ensures all committed `StreamId::Mail` messages are indexed in SQLite FTS5.
    /// Returns the number of newly indexed messages.
    pub fn backfill_mail_fts(&self) -> Result<usize, StoreError> {
        let mut conn = self.inner.conn();
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let count = backfill_mail_fts_tx(&tx)?;
        tx.commit()?;
        Ok(count)
    }

    /// Full-text search over dissolved `StreamId::Mail` messages via SQLite FTS5.
    /// Automatically backfills if unindexed `StreamId::Mail` entries exist.
    pub fn search_mail(
        &self,
        query: &str,
        seat_filter: Option<&str>,
        limit: usize,
    ) -> Result<Vec<MailFtsMatch>, StoreError> {
        let mut conn = self.inner.conn();
        search_mail_conn(&mut conn, query, seat_filter, limit)
    }
}

/// The single write capability for one stream.
pub struct StreamWriter {
    stream: StreamId,
    key: String,
    head: Seq,
    inner: Arc<Inner>,
}

impl StreamWriter {
    pub fn stream(&self) -> &StreamId {
        &self.stream
    }

    pub fn head(&self) -> Seq {
        self.head
    }

    /// The envelopes an earlier append with `idem` committed, if any.
    pub fn lookup(&self, idem: &IdemKey) -> Result<Option<Vec<Envelope>>, StoreError> {
        find_idem(&self.inner.conn(), &self.stream, idem)
    }

    /// Append a batch in one transaction. All or nothing.
    pub fn append(
        &mut self,
        by: &Principal,
        at: UnixMs,
        idem: Option<&IdemKey>,
        events: Vec<Event>,
    ) -> Result<Appended, StoreError> {
        if events.iter().any(|e| !e.fits(&self.stream)) {
            return Err(StoreError::WrongStream(self.stream.clone()));
        }
        if events.is_empty() {
            if let Some(idem) = idem
                && let Some(prior) = find_idem(&self.inner.conn(), &self.stream, idem)?
            {
                return Ok(Appended::Replayed(prior));
            }
            return Ok(Appended::Fresh(Vec::new()));
        }
        let committed = {
            let mut conn = self.inner.conn();
            let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            if let Some(idem) = idem
                && let Some(prior) = find_idem(&tx, &self.stream, idem)?
            {
                return Ok(Appended::Replayed(prior));
            }
            let found = head_of(&tx, &self.stream)?;
            if found != self.head {
                return Err(StoreError::HeadMoved {
                    expected: self.head,
                    found,
                });
            }
            let by_json = serde_json::to_string(by)?;
            let batch = i64::try_from(events.len())
                .map_err(|_| StoreError::Backend("append batch size exceeds i64".into()))?;
            let mut committed = Vec::with_capacity(events.len());
            let mut seq = self.head;
            {
                let mut insert = tx.prepare_cached(
                    "INSERT INTO entries(stream, seq, at, by, idem, batch, event) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                )?;
                for (i, event) in events.into_iter().enumerate() {
                    seq = seq.next();
                    let (row_idem, row_batch) = if i == 0 {
                        (idem.map(IdemKey::as_str), batch)
                    } else {
                        (None, 0)
                    };
                    insert.execute(params![
                        self.key,
                        seq.0 as i64,
                        at.0 as i64,
                        by_json,
                        row_idem,
                        row_batch,
                        serde_json::to_string(&event)?
                    ])?;
                    committed.push(Envelope {
                        stream: self.stream.clone(),
                        seq,
                        at,
                        by: by.clone(),
                        event,
                    });
                }
            }
            if self.stream == StreamId::Mail {
                for env in &committed {
                    index_mail_envelope(&tx, env)?;
                }
                set_mail_fts_watermark(&tx, seq)?;
            }
            if let Some(ref hook) = self.inner.hook {
                let tx_ctx = TxContext { tx: &tx };
                hook.on_append(&tx_ctx, &committed)?;
                if tx.is_autocommit() {
                    return Err(StoreError::Backend(
                        "commit hook illegally terminated enclosing SQLite transaction".into(),
                    ));
                }
            }
            tx.commit()?;
            self.head = seq;
            committed
        };
        if let Some(ref hook) = self.inner.hook {
            hook.after_commit(&committed);
        }
        Ok(Appended::Fresh(committed))
    }
}

impl Drop for StreamWriter {
    fn drop(&mut self) {
        self.inner.claimed().remove(&self.key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rex_wave_api::SeatName;
    use rex_wave_api::room::{RoomEvent, RoomOrigin, RoomRef};

    #[test]
    fn user_version_upgrades_from_zero_and_rejects_future_versions() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("ver.sqlite3");
        {
            let raw = Connection::open(&db_path).unwrap();
            raw.execute_batch(SCHEMA).unwrap();
            let v0: i64 = raw
                .query_row("PRAGMA user_version", [], |r| r.get(0))
                .unwrap();
            assert_eq!(v0, 0);
        }
        let upgraded = Journal::open(&db_path).unwrap();
        assert_eq!(upgraded.schema_version().unwrap(), JOURNAL_SCHEMA_VERSION);
        drop(upgraded);

        {
            let raw = Connection::open(&db_path).unwrap();
            raw.pragma_update(None, "user_version", JOURNAL_SCHEMA_VERSION + 7)
                .unwrap();
        }
        let err = match Journal::open(&db_path) {
            Ok(_) => panic!("future schema version must be rejected"),
            Err(e) => e,
        };
        assert!(matches!(
            err,
            StoreError::UnsupportedSchemaVersion {
                found,
                max_supported: JOURNAL_SCHEMA_VERSION,
            } if found == JOURNAL_SCHEMA_VERSION + 7
        ));
    }

    #[test]
    fn empty_append_short_circuits_and_large_read_limit_does_not_wrap() {
        let j = Journal::in_memory().unwrap();
        let alice = Principal::Seat {
            seat: SeatName::parse("alice").unwrap(),
        };
        let room = RoomRef::parse_str("#general")
            .unwrap()
            .resolve(&alice)
            .unwrap();
        let stream = StreamId::Room { room: room.clone() };
        let mut w = j.claim(stream.clone()).unwrap();
        let empty = w.append(&alice, UnixMs(100), None, Vec::new()).unwrap();
        assert!(matches!(empty, Appended::Fresh(ref v) if v.is_empty()));
        assert_eq!(w.head(), Seq::ORIGIN);

        w.append(
            &alice,
            UnixMs(101),
            None,
            vec![Event::Room(RoomEvent::Opened {
                id: room,
                origin: RoomOrigin::Manual,
                topic: None,
            })],
        )
        .unwrap();
        let all = j.read(&stream, Seq::ORIGIN, usize::MAX).unwrap();
        assert_eq!(all.len(), 1);
    }

    #[test]
    fn commit_hook_is_atomic_with_append_and_skips_idempotent_replays() {
        use std::sync::OnceLock;
        use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

        struct TestHook {
            fail: AtomicBool,
            try_commit_sql: AtomicBool,
            try_rollback_recovery: AtomicBool,
            on_append_calls: AtomicUsize,
            after_commit_calls: AtomicUsize,
            observed_head_in_after_commit: AtomicU64,
            journal: OnceLock<Journal>,
            stream: StreamId,
        }

        impl CommitHook for TestHook {
            fn on_init(&self, ctx: &mut InitContext<'_>) -> Result<(), StoreError> {
                assert!(ctx.execute_ddl("COMMIT;").is_err());
                assert!(ctx.execute_ddl("PRAGMA user_version = 99;").is_err());
                ctx.execute_ddl(
                    "CREATE TABLE IF NOT EXISTS side_index(seq INTEGER PRIMARY KEY, stream TEXT NOT NULL) STRICT;
                     CREATE TABLE IF NOT EXISTS side_audit(cnt INTEGER NOT NULL) STRICT;
                     CREATE TRIGGER IF NOT EXISTS side_index_audit AFTER INSERT ON side_index
                     BEGIN
                         INSERT INTO side_audit(cnt) VALUES (NEW.seq);
                     END;",
                )
            }

            fn on_append(
                &self,
                tx: &TxContext<'_, '_>,
                committed: &[Envelope],
            ) -> Result<(), StoreError> {
                self.on_append_calls.fetch_add(1, Ordering::SeqCst);
                if self.try_commit_sql.load(Ordering::SeqCst) {
                    return tx.execute_sql("COMMIT", &[]).map(|_| ());
                }
                if self.try_rollback_recovery.load(Ordering::SeqCst) {
                    tx.execute_sql(
                        "INSERT INTO side_index(seq, stream) VALUES (1, 'seed')",
                        &[],
                    )?;
                    let _ = tx.execute_sql(
                        "INSERT OR ROLLBACK INTO side_index(seq, stream) VALUES (1, 'dup')",
                        &[],
                    );
                    // Enclosing transaction was rolled back into autocommit mode; any recovery
                    // write MUST be rejected before executing so nothing persists outside a tx.
                    return tx
                        .execute_sql(
                            "INSERT INTO side_index(seq, stream) VALUES (99, 'escaped')",
                            &[],
                        )
                        .map(|_| ());
                }
                if self.fail.load(Ordering::SeqCst) {
                    return Err(StoreError::Backend("injected hook failure".into()));
                }
                for env in committed {
                    let s = env.seq.0.to_string();
                    let k = key(&env.stream);
                    tx.execute_sql(
                        "INSERT INTO side_index(seq, stream) VALUES (CAST(?1 AS INTEGER), ?2)",
                        &[&s, &k],
                    )?;
                }
                Ok(())
            }

            fn after_commit(&self, _committed: &[Envelope]) {
                if let Some(j) = self.journal.get() {
                    let h = j
                        .head(&self.stream)
                        .expect("journal unlocked in after_commit");
                    self.observed_head_in_after_commit
                        .store(h.0, Ordering::SeqCst);
                }
                self.after_commit_calls.fetch_add(1, Ordering::SeqCst);
            }
        }

        let alice = Principal::Seat {
            seat: SeatName::parse("alice").unwrap(),
        };
        let room = RoomRef::parse_str("#general")
            .unwrap()
            .resolve(&alice)
            .unwrap();
        let stream = StreamId::Room { room: room.clone() };
        let hook = Arc::new(TestHook {
            fail: AtomicBool::new(true),
            try_commit_sql: AtomicBool::new(true),
            try_rollback_recovery: AtomicBool::new(true),
            on_append_calls: AtomicUsize::new(0),
            after_commit_calls: AtomicUsize::new(0),
            observed_head_in_after_commit: AtomicU64::new(0),
            journal: OnceLock::new(),
            stream: stream.clone(),
        });
        let j = Journal::in_memory_with_hook(Some(hook.clone())).unwrap();
        let _ = hook.journal.set(j.clone());
        let mut w = j.claim(stream.clone()).unwrap();
        let idem = IdemKey::parse("post-1").unwrap();
        let ev = Event::Room(RoomEvent::Opened {
            id: room,
            origin: RoomOrigin::Manual,
            topic: None,
        });

        // Transaction-control SQL (`COMMIT`) inside `on_append` is rejected with 0 rows committed.
        assert!(
            w.append(&alice, UnixMs(100), Some(&idem), vec![ev.clone()])
                .is_err()
        );
        assert_eq!(w.head(), Seq::ORIGIN);
        assert_eq!(j.head(&stream).unwrap(), Seq::ORIGIN);
        assert_eq!(hook.after_commit_calls.load(Ordering::SeqCst), 0);
        hook.try_commit_sql.store(false, Ordering::SeqCst);

        // Constraint-induced `INSERT OR ROLLBACK` followed by a recovery write is rejected
        // BEFORE executing in autocommit mode, leaving 0 rows in `side_index` or `entries`.
        assert!(
            w.append(&alice, UnixMs(100), Some(&idem), vec![ev.clone()])
                .is_err()
        );
        assert_eq!(w.head(), Seq::ORIGIN);
        assert_eq!(j.head(&stream).unwrap(), Seq::ORIGIN);
        let leaked_rows: i64 = j
            .inner
            .conn()
            .query_row("SELECT COUNT(*) FROM side_index", [], |r| r.get(0))
            .unwrap();
        assert_eq!(
            leaked_rows, 0,
            "recovery write must not execute in autocommit mode"
        );
        hook.try_rollback_recovery.store(false, Ordering::SeqCst);

        // Failing hook rolls back `entries` and leaves `head` at ORIGIN.
        assert!(
            w.append(&alice, UnixMs(100), Some(&idem), vec![ev.clone()])
                .is_err()
        );
        assert_eq!(w.head(), Seq::ORIGIN);
        assert_eq!(j.head(&stream).unwrap(), Seq::ORIGIN);
        assert_eq!(hook.on_append_calls.load(Ordering::SeqCst), 3);
        assert_eq!(hook.after_commit_calls.load(Ordering::SeqCst), 0);

        // Succeeding retry commits `entries`, `side_index`, and the `CREATE TRIGGER` audit row,
        // and `after_commit` reads the committed head on the cloned Journal without deadlocking.
        hook.fail.store(false, Ordering::SeqCst);
        let first = w
            .append(&alice, UnixMs(100), Some(&idem), vec![ev.clone()])
            .unwrap();
        assert!(matches!(first, Appended::Fresh(_)));
        assert_eq!(w.head(), Seq(1));
        assert_eq!(hook.observed_head_in_after_commit.load(Ordering::SeqCst), 1);
        assert_eq!(hook.on_append_calls.load(Ordering::SeqCst), 4);
        assert_eq!(hook.after_commit_calls.load(Ordering::SeqCst), 1);
        let trigger_rows: i64 = j
            .inner
            .conn()
            .query_row("SELECT COUNT(*) FROM side_audit WHERE cnt = 1", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(trigger_rows, 1);

        // Idempotent replay does NOT re-invoke `on_append` or `after_commit`.
        let replay = w
            .append(&alice, UnixMs(200), Some(&idem), vec![ev])
            .unwrap();
        assert!(matches!(replay, Appended::Replayed(_)));
        assert_eq!(hook.on_append_calls.load(Ordering::SeqCst), 4);
        assert_eq!(hook.after_commit_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn mail_fts5_indexes_transactionally_filters_by_seat_and_backfills_legacy_rows() {
        use rex_wave_api::mail::{LetterPriority, MailEvent, MailMessage, MailOrigin};
        use rex_wave_api::{SeatName, Sha256Hex};
        use std::path::PathBuf;

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("fts.sqlite3");
        let alice = SeatName::parse("alice").unwrap();
        let bob = SeatName::parse("bob").unwrap();
        let carol = SeatName::parse("carol").unwrap();

        let msg1 = MailMessage {
            sha256: Sha256Hex::parse("a".repeat(64)).unwrap(),
            id: "1795500000001-alice-to-bob-11111111".into(),
            from: "alice".into(),
            to: vec![bob.clone()],
            cc: Vec::new(),
            unseated_recipients: Vec::new(),
            subject: "OAuth refresh token rotation".into(),
            body: "Rotate auth-v2 refresh tokens with atomic WAL commit.".into(),
            path: PathBuf::from("mail/1795500000001-alice-to-bob-11111111.md"),
            priority: LetterPriority::High,
            topic: Some("auth-v2".into()),
            in_reply_to: None,
            refs: Vec::new(),
            created_at: UnixMs(1_795_500_000_001),
            created_at_iso: "2026-11-26T00:00:00Z".into(),
            receipt_only: false,
            room: None,
            raw_markdown: "---\nfrom: alice\nto: bob\n---\n\nRotate auth-v2 refresh tokens.\n"
                .into(),
            raw_bytes_b64: None,
            origin: MailOrigin::Send,
        };
        let msg2 = MailMessage {
            sha256: Sha256Hex::parse("b".repeat(64)).unwrap(),
            id: "1795500000002-carol-to-alice-22222222".into(),
            from: "carol".into(),
            to: vec![alice.clone()],
            cc: Vec::new(),
            unseated_recipients: Vec::new(),
            subject: "Quarterly storage review".into(),
            body: "SQLite FTS5 indexing covers every dissolved letter.".into(),
            path: PathBuf::from("mail/1795500000002-carol-to-alice-22222222.md"),
            priority: LetterPriority::Normal,
            topic: None,
            in_reply_to: None,
            refs: Vec::new(),
            created_at: UnixMs(1_795_500_000_002),
            created_at_iso: "2026-11-26T00:00:01Z".into(),
            receipt_only: false,
            room: None,
            raw_markdown: "---\nfrom: carol\nto: alice\n---\n\nSQLite FTS5 indexing.\n".into(),
            raw_bytes_b64: None,
            origin: MailOrigin::Send,
        };

        {
            let j = Journal::open(&db_path).unwrap();
            let mut w = j.claim(StreamId::Mail).unwrap();
            w.append(
                &Principal::Seat {
                    seat: alice.clone(),
                },
                msg1.created_at,
                Some(&IdemKey::parse("m1").unwrap()),
                vec![Event::Mail(MailEvent::MessageCommitted {
                    message: Box::new(msg1.clone()),
                    mutated_after_ack: false,
                    prior_ack_sha: None,
                    send_idem: None,
                })],
            )
            .unwrap();
            w.append(
                &Principal::Seat {
                    seat: carol.clone(),
                },
                msg2.created_at,
                Some(&IdemKey::parse("m2").unwrap()),
                vec![Event::Mail(MailEvent::MessageCommitted {
                    message: Box::new(msg2.clone()),
                    mutated_after_ack: false,
                    prior_ack_sha: None,
                    send_idem: None,
                })],
            )
            .unwrap();

            // Hyphenated term must match as phrase, not FTS5 NOT operator.
            let hyphen = j.search_mail("auth-v2", None, 10).unwrap();
            assert_eq!(hyphen.len(), 1);
            assert_eq!(hyphen[0].sha256, msg1.sha256.as_str());

            // Seat filter restricts hits to sender/recipient participation.
            let bob_hits = j.search_mail("SQLite", Some("bob"), 10).unwrap();
            assert!(bob_hits.is_empty(), "bob must not see carol->alice mail");
            let alice_hits = j.search_mail("SQLite", Some("alice"), 10).unwrap();
            assert_eq!(alice_hits.len(), 1);
            assert_eq!(alice_hits[0].sha256, msg2.sha256.as_str());

            // Simulate FTS5 drift (extra orphan FTS row) so `fts_count != meta_count` rebuilds.
            j.inner
                .conn()
                .execute(
                    "INSERT INTO mail_fts(rowid, sha256, msg_id, from_seat, recipients, subject, topic, body, path)
                     VALUES (999999, 'orphan', 'orphan', 'alice', '', 'orphan', '', 'orphan', 'orphan.md')",
                    [],
                )
                .unwrap();
        }

        let reopened = Journal::open(&db_path).unwrap();
        let hits = reopened.search_mail("rotation", None, 10).unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].sha256, msg1.sha256.as_str());
        assert!(reopened.search_mail("orphan", None, 10).unwrap().is_empty());
        assert_eq!(reopened.backfill_mail_fts().unwrap(), 0);
    }
}
