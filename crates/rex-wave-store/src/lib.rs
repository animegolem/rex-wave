//! # rex-wave-store, the journal
//!
//! One append-only table keyed by `(stream, seq)`:
//!
//! ```sql
//! CREATE TABLE entries(
//!   stream TEXT NOT NULL,     -- canonical JSON of StreamId
//!   seq    INTEGER NOT NULL,  -- 1.. per stream, gapless
//!   at     INTEGER NOT NULL,  -- UnixMs
//!   by     TEXT NOT NULL,     -- JSON of Principal
//!   idem   TEXT,              -- idempotency key, on the first row of a batch
//!   batch  INTEGER NOT NULL,  -- rows in this row's batch (first row only)
//!   event  TEXT NOT NULL,     -- JSON of Event
//!   PRIMARY KEY(stream, seq),
//!   UNIQUE(stream, idem)
//! ) STRICT;
//! ```
//!
//! Invariants, encoded rather than documented:
//! * **Single writer per stream.** [`Journal::claim`] hands out at most one
//!   [`StreamWriter`] per stream per process. It is not `Clone`, and dropping
//!   it releases the claim.
//! * **Gapless seq.** Assigned inside the append transaction from the writer's
//!   cached head; a mismatch with the table is [`StoreError::HeadMoved`]
//!   (another process wrote the file).
//! * **Idempotent append.** A batch whose `idem` already exists on the stream
//!   returns the original envelopes instead of appending.
//! * **Event fits stream.** `Event::fits` is checked on append.
//!
//! The SQLite schema is private; nothing outside this crate sees rusqlite.

mod hook_sql;
mod journal;
mod mail_fts;

pub use hook_sql::{CommitHook, InitContext, TxContext};
pub use journal::{Journal, StreamWriter};
pub use mail_fts::MailFtsMatch;

use rex_wave_api::{Envelope, Seq, StreamId};

pub const JOURNAL_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("stream {0:?} already has a live writer")]
    AlreadyClaimed(StreamId),
    #[error("event does not belong on stream {0:?}")]
    WrongStream(StreamId),
    #[error("head moved underneath writer (expected {expected:?}, found {found:?})")]
    HeadMoved { expected: Seq, found: Seq },
    #[error("unsupported journal schema version {found} (max supported: {max_supported})")]
    UnsupportedSchemaVersion { found: u32, max_supported: u32 },
    #[error("storage: {0}")]
    Backend(String),
}

impl From<rusqlite::Error> for StoreError {
    fn from(e: rusqlite::Error) -> Self {
        StoreError::Backend(e.to_string())
    }
}

impl From<serde_json::Error> for StoreError {
    fn from(e: serde_json::Error) -> Self {
        StoreError::Backend(format!("codec: {e}"))
    }
}

/// Result of an append: freshly committed, or the envelopes an earlier
/// append with the same idempotency key committed.
#[derive(Debug)]
pub enum Appended {
    Fresh(Vec<Envelope>),
    Replayed(Vec<Envelope>),
}

impl Appended {
    pub fn envelopes(&self) -> &[Envelope] {
        match self {
            Appended::Fresh(v) | Appended::Replayed(v) => v,
        }
    }
}
