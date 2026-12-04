use crate::StoreError;
use rex_wave_api::Envelope;
use rusqlite::Connection;

fn strip_sql_leading_trivia(mut sql: &str) -> &str {
    loop {
        let trimmed = sql.trim_start();
        if let Some(rest) = trimmed.strip_prefix("--") {
            sql = match rest.find('\n') {
                Some(idx) => &rest[idx + 1..],
                None => "",
            };
        } else if let Some(rest) = trimmed.strip_prefix("/*") {
            sql = match rest.find("*/") {
                Some(idx) => &rest[idx + 2..],
                None => "",
            };
        } else {
            return trimmed;
        }
    }
}

fn leading_sql_verb(sql: &str) -> &str {
    let clean = strip_sql_leading_trivia(sql);
    let end = clean
        .find(|c: char| !c.is_ascii_alphabetic())
        .unwrap_or(clean.len());
    &clean[..end]
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SqlLexState {
    Code,
    Single,
    Double,
    Backtick,
    Bracket,
}

fn top_level_semicolons(sql: &str) -> Vec<usize> {
    let mut semis = Vec::new();
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let mut state = SqlLexState::Code;
    while i < bytes.len() {
        let b = bytes[i];
        match state {
            SqlLexState::Code => {
                if b == b'-' && i + 1 < bytes.len() && bytes[i + 1] == b'-' {
                    i += 2;
                    while i < bytes.len() && bytes[i] != b'\n' {
                        i += 1;
                    }
                    continue;
                }
                if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
                    i += 2;
                    while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                        i += 1;
                    }
                    i = (i + 2).min(bytes.len());
                    continue;
                }
                match b {
                    b'\'' => state = SqlLexState::Single,
                    b'"' => state = SqlLexState::Double,
                    b'`' => state = SqlLexState::Backtick,
                    b'[' => state = SqlLexState::Bracket,
                    b';' => semis.push(i),
                    _ => {}
                }
            }
            SqlLexState::Single if b == b'\'' => {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                state = SqlLexState::Code;
            }
            SqlLexState::Double if b == b'"' => {
                if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                    i += 2;
                    continue;
                }
                state = SqlLexState::Code;
            }
            SqlLexState::Backtick if b == b'`' => {
                if i + 1 < bytes.len() && bytes[i + 1] == b'`' {
                    i += 2;
                    continue;
                }
                state = SqlLexState::Code;
            }
            SqlLexState::Bracket if b == b']' => {
                state = SqlLexState::Code;
            }
            _ => {}
        }
        i += 1;
    }
    semis
}

fn is_incomplete_sqlite_err(err: &rusqlite::Error) -> bool {
    matches!(
        err,
        rusqlite::Error::SqliteFailure(_, Some(msg))
            if msg.eq_ignore_ascii_case("incomplete input")
    )
}

/// Sealed initialization handle passed to [`CommitHook::on_init`]. Keeps
/// `rusqlite` and transaction control private to `rex-wave-store`.
pub struct InitContext<'a> {
    pub(crate) conn: &'a Connection,
}

impl InitContext<'_> {
    pub fn execute_ddl(&mut self, sql: &str) -> Result<(), StoreError> {
        if self.conn.is_autocommit() {
            return Err(StoreError::Backend(
                "init hook called outside an active SQLite transaction".into(),
            ));
        }
        let mut start = 0usize;
        while start < sql.len() {
            let rem = strip_sql_leading_trivia(&sql[start..]);
            if rem.is_empty() {
                break;
            }
            let verb = leading_sql_verb(rem);
            if !verb.eq_ignore_ascii_case("CREATE") {
                return Err(StoreError::Backend(format!(
                    "init hook DDL only allows CREATE statements (got {verb:?})"
                )));
            }
            let semis = top_level_semicolons(&sql[start..]);
            let mut executed = false;
            for rel_semi in semis {
                let end = start + rel_semi;
                let candidate = &sql[start..=end];
                match self.conn.prepare(candidate) {
                    Ok(mut stmt) => {
                        if self.conn.is_autocommit() {
                            return Err(StoreError::Backend(
                                "init hook called outside an active SQLite transaction".into(),
                            ));
                        }
                        stmt.execute([])?;
                        if self.conn.is_autocommit() {
                            return Err(StoreError::Backend(
                                "init hook illegally terminated enclosing SQLite transaction"
                                    .into(),
                            ));
                        }
                        start = end + 1;
                        executed = true;
                        break;
                    }
                    Err(e) if is_incomplete_sqlite_err(&e) => continue,
                    Err(e) => return Err(e.into()),
                }
            }
            if !executed {
                if self.conn.is_autocommit() {
                    return Err(StoreError::Backend(
                        "init hook called outside an active SQLite transaction".into(),
                    ));
                }
                let mut stmt = self.conn.prepare(&sql[start..])?;
                stmt.execute([])?;
                if self.conn.is_autocommit() {
                    return Err(StoreError::Backend(
                        "init hook illegally terminated enclosing SQLite transaction".into(),
                    ));
                }
                break;
            }
        }
        Ok(())
    }
}

/// Sealed transaction handle passed to [`CommitHook::on_append`] inside the
/// same `IMMEDIATE` SQLite transaction that appends `entries`.
pub struct TxContext<'a, 'conn> {
    pub(crate) tx: &'a rusqlite::Transaction<'conn>,
}

impl TxContext<'_, '_> {
    pub fn execute_sql(&self, sql: &str, text_params: &[&str]) -> Result<usize, StoreError> {
        if self.tx.is_autocommit() {
            return Err(StoreError::Backend(
                "commit hook called after enclosing SQLite transaction ended".into(),
            ));
        }
        let verb = leading_sql_verb(sql);
        if !matches!(
            verb.to_ascii_uppercase().as_str(),
            "INSERT" | "UPDATE" | "DELETE" | "REPLACE"
        ) {
            return Err(StoreError::Backend(format!(
                "commit hook SQL only allows single INSERT/UPDATE/DELETE/REPLACE statements (got {verb:?})"
            )));
        }
        let mut stmt = self.tx.prepare(sql)?;
        let count = stmt.execute(rusqlite::params_from_iter(text_params.iter()))?;
        if self.tx.is_autocommit() {
            return Err(StoreError::Backend(
                "commit hook illegally terminated enclosing SQLite transaction".into(),
            ));
        }
        Ok(count)
    }
}

/// Atomic side-table / outbox hook invoked inside [`crate::StreamWriter::append`]'s
/// `IMMEDIATE` transaction before `COMMIT`, plus an optional post-commit wakeup.
pub trait CommitHook: Send + Sync + 'static {
    fn on_init(&self, _ctx: &mut InitContext<'_>) -> Result<(), StoreError> {
        Ok(())
    }

    fn on_append(
        &self,
        _tx: &TxContext<'_, '_>,
        _committed: &[Envelope],
    ) -> Result<(), StoreError> {
        Ok(())
    }

    fn after_commit(&self, _committed: &[Envelope]) {}
}
