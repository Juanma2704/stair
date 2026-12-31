// SPDX-License-Identifier: Apache-2.0
//! What one connection of the Lake front holds: its transaction, savepoints and cursors, and the
//! commands that change them. The commands are those `postgres_fdw` sends (P13.13 D4, E5); any
//! other is refused.

use std::sync::Arc;

use arrow::array::RecordBatch;
use pgwire::api::results::FieldInfo;
use pgwire::messages::data::DataRow;
use pgwire::messages::response::TransactionStatus;
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::tokenizer::{Location, Token, TokenWithSpan, Tokenizer};
use stair_table::{AnswerRoom, FrontQuery};

use super::Refusal;
use super::text::Rows;

const NO_TRANSACTION: &str = "25P01";
const NO_CURSOR: &str = "34000";
const NO_SAVEPOINT: &str = "3B001";

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Command {
    Start,
    Set,
    Commit,
    Abort,
    Savepoint(String),
    Release(String),
    RollbackTo(String),
    Deallocate { all: bool },
    Declare { cursor: String, query: String },
    Fetch { count: usize, cursor: String },
    Close(String),
}

/// Keywords are matched without case. A name is folded as Postgres folds it.
struct Words<'a> {
    tokens: &'a [TokenWithSpan],
    next: usize,
}

impl<'a> Words<'a> {
    fn token(&mut self) -> Option<&'a TokenWithSpan> {
        let token = self.tokens.get(self.next);
        self.next += 1;
        token
    }

    /// Takes the next token when it is the unquoted word `keyword`.
    fn take(&mut self, keyword: &str) -> bool {
        let found = matches!(
            self.tokens.get(self.next).map(|held| &held.token),
            Some(Token::Word(word))
                if word.quote_style.is_none() && word.value.eq_ignore_ascii_case(keyword)
        );
        self.next += usize::from(found);
        found
    }

    fn name(&mut self) -> Option<String> {
        match &self.token()?.token {
            Token::Word(word) if word.quote_style.is_some() => Some(word.value.clone()),
            Token::Word(word) => Some(word.value.to_ascii_lowercase()),
            _ => None,
        }
    }

    fn count(&mut self) -> Option<usize> {
        match &self.token()?.token {
            Token::Number(digits, _) => digits.parse().ok(),
            _ => None,
        }
    }

    fn at_end(&self) -> bool {
        self.next >= self.tokens.len()
    }
}

/// The byte of `text` at a tokenizer location: a line and a character in it, both from 1.
fn byte_at(text: &str, at: Location) -> usize {
    let line = usize::try_from(at.line.saturating_sub(1)).unwrap_or(usize::MAX);
    let column = usize::try_from(at.column.saturating_sub(1)).unwrap_or(usize::MAX);
    let start: usize = text.split_inclusive('\n').take(line).map(str::len).sum();
    let rest = &text[start..];
    start
        + rest
            .char_indices()
            .nth(column)
            .map_or(rest.len(), |(i, _)| i)
}

fn refused(command: &str) -> Refusal {
    Refusal::new(
        "0A000",
        format!("stair cannot run {command} on a Lake table"),
    )
}

/// One command, from the tokens between two semicolons. `text` ends at the closing semicolon.
fn command(text: &str, tokens: &[TokenWithSpan]) -> Result<Command, Refusal> {
    let mut words = Words { tokens, next: 0 };
    let first = match tokens.first().map(|held| &held.token) {
        Some(Token::Word(word)) => word.value.to_ascii_uppercase(),
        _ => return Err(refused("this statement")),
    };
    words.next = 1;
    let done = match first.as_str() {
        // The rest of both is the client's own setup, which changes no answer of the front.
        "START" if words.take("TRANSACTION") => return Ok(Command::Start),
        "SET" => return Ok(Command::Set),
        "COMMIT" => {
            words.take("TRANSACTION");
            Some(Command::Commit)
        }
        "ABORT" => {
            words.take("TRANSACTION");
            Some(Command::Abort)
        }
        "SAVEPOINT" => words.name().map(Command::Savepoint),
        "RELEASE" => {
            words.take("SAVEPOINT");
            words.name().map(Command::Release)
        }
        "ROLLBACK" => {
            let _ = words.take("WORK") || words.take("TRANSACTION");
            if words.take("TO") {
                words.take("SAVEPOINT");
                words.name().map(Command::RollbackTo)
            } else {
                None
            }
        }
        "DEALLOCATE" => {
            words.take("PREPARE");
            let all = words.take("ALL");
            (all || words.name().is_some()).then_some(Command::Deallocate { all })
        }
        "DECLARE" => {
            let cursor = words.name();
            match cursor.filter(|_| words.take("CURSOR") && words.take("FOR")) {
                Some(cursor) => {
                    let start = words.token().ok_or_else(|| refused("an empty DECLARE"))?;
                    let query = text[byte_at(text, start.span.start)..].to_owned();
                    return Ok(Command::Declare { cursor, query });
                }
                None => None,
            }
        }
        "FETCH" => {
            let count = words.count();
            let from = words.take("FROM") || words.take("IN");
            match (count.filter(|_| from), words.name()) {
                (Some(count), Some(cursor)) => Some(Command::Fetch { count, cursor }),
                _ => None,
            }
        }
        "CLOSE" => words.name().map(Command::Close),
        _ => None,
    };
    done.filter(|_| words.at_end())
        .ok_or_else(|| refused(&format!("this form of {first}")))
}

/// The commands of one query message, in order.
pub(super) fn commands(text: &str) -> Result<Vec<Command>, Refusal> {
    let dialect = PostgreSqlDialect {};
    let tokens: Vec<TokenWithSpan> = Tokenizer::new(&dialect, text)
        .tokenize_with_location()
        .map_err(|error| Refusal::new("42601", format!("syntax error: {}", error.message)))?
        .into_iter()
        .filter(|held| !matches!(held.token, Token::Whitespace(_)))
        .collect();
    tokens
        .split(|held| held.token == Token::SemiColon)
        .filter(|part| !part.is_empty())
        .map(|part| {
            let last = part[part.len() - 1].span.end;
            command(&text[..byte_at(text, last)], part)
        })
        .collect()
}

#[derive(Default, PartialEq, Eq, Clone, Copy, Debug)]
enum Block {
    #[default]
    Idle,
    Open,
    /// An error in a transaction holds until it ends.
    Failed,
}

struct Savepoint {
    name: String,
    /// The cursors opened before it, which a rollback to it keeps.
    opened: u64,
}

struct Cursor {
    name: String,
    /// Its place among all cursors of the connection.
    order: u64,
    rows: Rows,
}

#[derive(Default)]
pub(super) struct Session {
    block: Block,
    savepoints: Vec<Savepoint>,
    cursors: Vec<Cursor>,
    opened: u64,
}

/// What a command that needs no engine answers.
pub(super) enum Reply {
    Tag(&'static str),
    Rows(Arc<Vec<FieldInfo>>, Vec<DataRow>),
}

fn outside(command: &str) -> Refusal {
    Refusal::new(
        NO_TRANSACTION,
        format!("{command} can only be used in transaction blocks"),
    )
}

fn no_cursor(name: &str) -> Refusal {
    Refusal::new(NO_CURSOR, format!("cursor \"{name}\" does not exist"))
}

impl Session {
    pub(super) fn status(&self) -> TransactionStatus {
        match self.block {
            Block::Idle => TransactionStatus::Idle,
            Block::Open => TransactionStatus::Transaction,
            Block::Failed => TransactionStatus::Error,
        }
    }

    pub(super) fn fail(&mut self) {
        if self.block == Block::Open {
            self.block = Block::Failed;
        }
    }

    /// Refuses `command` in a failed transaction unless it ends the failure.
    pub(super) fn admit(&self, command: &Command) -> Result<(), Refusal> {
        let ends = matches!(
            command,
            Command::Commit | Command::Abort | Command::RollbackTo(_)
        );
        if self.block == Block::Failed && !ends {
            return Err(Refusal::new(
                "25P02",
                "current transaction is aborted, commands ignored until end of transaction block",
            ));
        }
        Ok(())
    }

    /// Whether a cursor of this name can be declared now; asked before the query runs.
    pub(super) fn can_declare(&self, name: &str) -> Result<(), Refusal> {
        if self.block == Block::Idle {
            return Err(outside("DECLARE CURSOR"));
        }
        if self.cursors.iter().any(|cursor| cursor.name == name) {
            return Err(Refusal::new(
                "42P03",
                format!("cursor \"{name}\" already exists"),
            ));
        }
        Ok(())
    }

    pub(super) fn declare(&mut self, name: String, rows: Rows) {
        self.opened += 1;
        self.cursors.push(Cursor {
            name,
            order: self.opened,
            rows,
        });
    }

    pub(super) fn cursor(&self, name: &str) -> Result<&Rows, Refusal> {
        self.cursors
            .iter()
            .find(|cursor| cursor.name == name)
            .map(|cursor| &cursor.rows)
            .ok_or_else(|| no_cursor(name))
    }

    fn cursor_mut(&mut self, name: &str) -> Result<&mut Rows, Refusal> {
        self.cursors
            .iter_mut()
            .find(|cursor| cursor.name == name)
            .map(|cursor| &mut cursor.rows)
            .ok_or_else(|| no_cursor(name))
    }

    /// The query to run whole before `count` rows of the cursor `name` can be fetched.
    pub(super) fn rest_for(&self, name: &str, count: usize) -> Option<Arc<FrontQuery>> {
        self.cursor(name).ok()?.rest_for(count)
    }

    pub(super) fn complete(
        &mut self,
        name: &str,
        whole: Vec<RecordBatch>,
        room: AnswerRoom,
    ) -> Result<(), Refusal> {
        self.cursor_mut(name)?.complete(whole, room)
    }

    fn savepoint(&self, name: &str) -> Result<usize, Refusal> {
        self.savepoints
            .iter()
            .rposition(|savepoint| savepoint.name == name)
            .ok_or_else(|| {
                Refusal::new(NO_SAVEPOINT, format!("savepoint \"{name}\" does not exist"))
            })
    }

    fn end(&mut self) {
        self.block = Block::Idle;
        self.savepoints.clear();
        self.cursors.clear();
    }

    /// Runs any command but `DECLARE`, which needs the engine first.
    pub(super) fn run(&mut self, command: &Command) -> Result<Reply, Refusal> {
        self.admit(command)?;
        let tag = match command {
            Command::Start => {
                self.block = Block::Open;
                "START TRANSACTION"
            }
            Command::Set => "SET",
            Command::Commit => {
                let tag = if self.block == Block::Failed {
                    "ROLLBACK"
                } else {
                    "COMMIT"
                };
                self.end();
                tag
            }
            Command::Abort => {
                self.end();
                "ROLLBACK"
            }
            Command::Savepoint(name) => {
                if self.block == Block::Idle {
                    return Err(outside("SAVEPOINT"));
                }
                self.savepoints.push(Savepoint {
                    name: name.clone(),
                    opened: self.opened,
                });
                "SAVEPOINT"
            }
            Command::Release(name) => {
                let at = self.savepoint(name)?;
                self.savepoints.truncate(at);
                "RELEASE"
            }
            Command::RollbackTo(name) => {
                let at = self.savepoint(name)?;
                let opened = self.savepoints[at].opened;
                self.savepoints.truncate(at + 1);
                self.cursors.retain(|cursor| cursor.order <= opened);
                self.block = Block::Open;
                "ROLLBACK"
            }
            Command::Deallocate { all: true } => "DEALLOCATE ALL",
            Command::Deallocate { all: false } => "DEALLOCATE",
            Command::Declare { .. } => {
                return Err(Refusal::new("XX000", "DECLARE without its answer"));
            }
            Command::Fetch { count, cursor } => {
                let rows = self.cursor_mut(cursor)?;
                let portion = rows.take(*count)?;
                return Ok(Reply::Rows(rows.fields(), portion));
            }
            Command::Close(name) => {
                let at = self.cursors.iter().position(|cursor| &cursor.name == name);
                self.cursors.remove(at.ok_or_else(|| no_cursor(name))?);
                "CLOSE CURSOR"
            }
        };
        Ok(Reply::Tag(tag))
    }
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::Schema;
    use stair_table::AnswerMemory;

    use super::*;
    use crate::lake_front::Answer;

    fn rows() -> Rows {
        let answer = Answer {
            schema: Arc::new(Schema::empty()),
            batches: Vec::new(),
            rest: None,
        };
        Rows::new(answer, AnswerMemory::default().room()).expect("no columns")
    }

    fn one(text: &str) -> Command {
        let mut parsed = commands(text).expect("accepted");
        assert_eq!(parsed.len(), 1, "{text}");
        parsed.remove(0)
    }

    fn run(session: &mut Session, text: &str) -> Result<&'static str, &'static str> {
        match session.run(&one(text)) {
            Ok(Reply::Tag(tag)) => Ok(tag),
            Ok(Reply::Rows(..)) => Ok("FETCH"),
            Err(refusal) => {
                session.fail();
                Err(refusal.code)
            }
        }
    }

    #[test]
    fn p1313_front_takes_what_postgres_fdw_sends() {
        for (text, command) in [
            (
                "START TRANSACTION ISOLATION LEVEL REPEATABLE READ",
                Command::Start,
            ),
            ("SET datestyle = ISO", Command::Set),
            ("COMMIT TRANSACTION", Command::Commit),
            ("ABORT TRANSACTION", Command::Abort),
            ("SAVEPOINT s2", Command::Savepoint("s2".to_owned())),
            ("RELEASE SAVEPOINT s2", Command::Release("s2".to_owned())),
            ("DEALLOCATE ALL", Command::Deallocate { all: true }),
            ("CLOSE c1", Command::Close("c1".to_owned())),
            (
                "FETCH 1000 FROM c1",
                Command::Fetch {
                    count: 1000,
                    cursor: "c1".to_owned(),
                },
            ),
        ] {
            assert_eq!(one(text), command, "{text}");
        }
        assert_eq!(
            commands("ROLLBACK TO SAVEPOINT s2; RELEASE SAVEPOINT s2").expect("two"),
            [
                Command::RollbackTo("s2".to_owned()),
                Command::Release("s2".to_owned()),
            ]
        );
        assert!(commands(" ; ").expect("empty").is_empty());
    }

    #[test]
    fn p1313_front_keeps_the_query_of_a_cursor_as_it_was_received() {
        let text = "DECLARE c1 CURSOR FOR\nSELECT 'ß;\n', \"A\" FROM t\n\tWHERE (b = $1::bigint)";
        assert_eq!(
            one(text),
            Command::Declare {
                cursor: "c1".to_owned(),
                query: "SELECT 'ß;\n', \"A\" FROM t\n\tWHERE (b = $1::bigint)".to_owned(),
            }
        );
    }

    #[test]
    fn p1313_front_refuses_every_other_statement() {
        for text in [
            "SELECT 1",
            "INSERT INTO t VALUES (1)",
            "BEGIN",
            "ROLLBACK",
            "COMMIT AND CHAIN",
            "START",
            "DECLARE c1 BINARY CURSOR FOR SELECT 1",
            "DECLARE c1 CURSOR FOR",
            "FETCH ALL FROM c1",
            "MOVE 1 IN c1",
            "COPY t TO STDOUT",
            "PREPARE p AS SELECT 1",
            "SET a = 1; DROP TABLE t",
            "(SELECT 1)",
        ] {
            let refusal = commands(text).expect_err(text);
            assert_eq!(refusal.code, "0A000", "{text}");
        }
        assert_eq!(commands("SELECT '").expect_err("open string").code, "42601");
    }

    #[test]
    fn p1313_front_rollback_to_a_savepoint_drops_the_cursors_opened_after_it() {
        let mut session = Session::default();
        assert_eq!(run(&mut session, "SAVEPOINT s"), Err(NO_TRANSACTION));
        assert!(session.can_declare("c1").is_err());
        run(&mut session, "START TRANSACTION").expect("start");
        session.declare("c1".to_owned(), rows());
        run(&mut session, "SAVEPOINT s2").expect("savepoint");
        session.declare("c2".to_owned(), rows());
        assert!(session.can_declare("c2").is_err(), "the name is taken");

        run(&mut session, "ROLLBACK TO SAVEPOINT s2").expect("rollback");
        assert!(session.cursor("c1").is_ok());
        assert!(session.cursor("c2").is_err());
        run(&mut session, "ROLLBACK TO s2").expect("the savepoint stays");
        run(&mut session, "RELEASE SAVEPOINT s2").expect("release");
        assert_eq!(
            run(&mut session, "ROLLBACK TO SAVEPOINT s2"),
            Err(NO_SAVEPOINT)
        );
    }

    #[test]
    fn p1313_front_holds_an_error_until_the_transaction_ends() {
        let mut session = Session::default();
        assert_eq!(run(&mut session, "CLOSE c9"), Err(NO_CURSOR));
        assert_eq!(session.status(), TransactionStatus::Idle);

        run(&mut session, "START TRANSACTION").expect("start");
        run(&mut session, "SAVEPOINT s2").expect("savepoint");
        assert_eq!(run(&mut session, "FETCH 1 FROM c9"), Err(NO_CURSOR));
        assert_eq!(session.status(), TransactionStatus::Error);
        assert_eq!(run(&mut session, "SET a = 1"), Err("25P02"));
        assert_eq!(run(&mut session, "RELEASE s2"), Err("25P02"));
        assert_eq!(run(&mut session, "ROLLBACK TO s2"), Ok("ROLLBACK"));
        assert_eq!(session.status(), TransactionStatus::Transaction);

        assert_eq!(run(&mut session, "CLOSE c9"), Err(NO_CURSOR));
        assert_eq!(run(&mut session, "COMMIT TRANSACTION"), Ok("ROLLBACK"));
        assert_eq!(session.status(), TransactionStatus::Idle);
    }
}
