// SPDX-License-Identifier: Apache-2.0
//! `stair sql`: a DuckDB-style shell. SQL ends at `;`. Meta commands start with `\` or `.`.

use std::io::Write;
use std::path::PathBuf;

use rustyline::completion::{Completer, Pair};
use rustyline::error::ReadlineError;
use rustyline::highlight::Highlighter;
use rustyline::hint::Hinter;
use rustyline::validate::{ValidationContext, ValidationResult, Validator};
use rustyline::{Context, Editor, Helper};
use serde_json::Value;

use crate::query::{self, Format, Style};
use crate::{Env, Http, Method};

const KEYWORDS: &[&str] = &[
    "SELECT",
    "FROM",
    "WHERE",
    "GROUP BY",
    "ORDER BY",
    "LIMIT",
    "JOIN",
    "LEFT JOIN",
    "ON",
    "AS",
    "AND",
    "OR",
    "NOT",
    "NULL",
    "COUNT",
    "SUM",
    "AVG",
    "MIN",
    "MAX",
    "DISTINCT",
    "WITH",
    "EXPLAIN",
];

pub const HELP: &str = "\
\\dt, .tables      list tables
\\d <t>, .schema <t>  columns and types of a table
\\head <t> [n]    first rows of a table (default 10)
\\x                toggle expanded rows
\\timing           toggle timing in the footer
\\format <f>, .mode <f>   table | csv | json | ndjson
\\q, .quit, Ctrl-D leave
SQL ends with ';'. Ctrl-C clears the line. Up-arrow recalls history.
";

#[derive(Debug, PartialEq, Eq)]
pub enum Meta {
    Tables,
    Describe(String),
    Head(String, Option<u64>),
    Expanded,
    Timing,
    Format(String),
    Help,
    Quit,
    Unknown(String),
}

/// `None` when the line is SQL, not a meta command.
pub fn meta(line: &str) -> Option<Meta> {
    let line = line.trim();
    if !line.starts_with(['\\', '.']) {
        return None;
    }
    let mut words = line[1..].split_whitespace();
    let name = words.next().unwrap_or_default();
    let arg = words.next().map(str::to_owned);
    let count = words.next().and_then(|n| n.parse().ok());
    Some(match (name, arg) {
        ("dt" | "tables", _) => Meta::Tables,
        ("d" | "schema" | "describe", Some(table)) => Meta::Describe(table),
        ("head" | "view", Some(table)) => Meta::Head(table, count),
        ("x", _) => Meta::Expanded,
        ("timing", _) => Meta::Timing,
        ("format" | "mode", Some(format)) => Meta::Format(format),
        ("?" | "h" | "help", _) => Meta::Help,
        ("q" | "quit" | "exit", _) => Meta::Quit,
        _ => Meta::Unknown(line.to_owned()),
    })
}

struct Shell {
    tables: Vec<String>,
}

impl Completer for Shell {
    type Candidate = Pair;

    fn complete(
        &self,
        line: &str,
        pos: usize,
        _: &Context<'_>,
    ) -> rustyline::Result<(usize, Vec<Pair>)> {
        let start = line[..pos]
            .rfind(|c: char| !(c.is_alphanumeric() || c == '_'))
            .map_or(0, |index| index + 1);
        let prefix = line[start..pos].to_ascii_lowercase();
        if prefix.is_empty() {
            return Ok((start, Vec::new()));
        }
        let names = self.tables.iter().map(String::as_str);
        let matches = names
            .chain(KEYWORDS.iter().copied())
            .filter(|word| word.to_ascii_lowercase().starts_with(&prefix))
            .map(|word| Pair {
                display: word.to_owned(),
                replacement: word.to_owned(),
            })
            .collect();
        Ok((start, matches))
    }
}

impl Hinter for Shell {
    type Hint = String;
}
impl Highlighter for Shell {}
impl Helper for Shell {}

impl Validator for Shell {
    /// A line is complete at `;` or when it is a meta command. Otherwise keep reading.
    fn validate(&self, ctx: &mut ValidationContext<'_>) -> rustyline::Result<ValidationResult> {
        let input = ctx.input().trim();
        let done = input.is_empty() || meta(input).is_some() || input.ends_with(';');
        Ok(if done {
            ValidationResult::Valid(None)
        } else {
            ValidationResult::Incomplete
        })
    }
}

fn table_names(env: &Env, http: &dyn Http, org: &str) -> Vec<String> {
    let Ok(request) = crate::request(env, Method::GET, &[org, "state"], None, None) else {
        return Vec::new();
    };
    let Ok(reply) = http.send(request) else {
        return Vec::new();
    };
    let body: Value = serde_json::from_str(&reply.body).unwrap_or_default();
    body["rows"]
        .as_array()
        .map(|rows| {
            rows.iter()
                .filter(|row| row["kind"].as_str() == Some("table"))
                .filter_map(|row| row["name"].as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

fn show(result: Result<(), crate::Failure>) {
    if let Err(failure) = result {
        eprintln!("{}", failure.message.trim_end());
    }
}

/// Runs the shell until `\q` or Ctrl-D. Returns the exit code.
pub fn run(env: &Env, http: &dyn Http, org: &str, profile: &str, history: Option<PathBuf>) -> i32 {
    let mut editor = match Editor::new() {
        Ok(editor) => editor,
        Err(error) => {
            eprintln!("terminal: {error}");
            return 1;
        }
    };
    editor.set_helper(Some(Shell {
        tables: table_names(env, http, org),
    }));
    if let Some(path) = &history {
        editor.load_history(path).ok();
    }
    let mut style = Style {
        format: Format::Table,
        color: true,
        expanded: false,
        timing: true,
    };
    let mut out = std::io::stdout();
    println!("stair sql · {org} @ {profile} · \\? for help, \\q to quit");
    let prompt = format!("{org} ❯ ");
    loop {
        match editor.readline(&prompt) {
            Ok(line) => {
                let line = line.trim().to_owned();
                if line.is_empty() {
                    continue;
                }
                editor.add_history_entry(line.as_str()).ok();
                match meta(&line) {
                    None => show(
                        query::run_statement(env, http, org, line.trim_end_matches(';'), None)
                            .map(|answer| query::print(&mut out, &answer, &style)),
                    ),
                    Some(Meta::Quit) => break,
                    Some(Meta::Help) => print!("{HELP}"),
                    Some(Meta::Expanded) => {
                        style.expanded = !style.expanded;
                        println!("expanded {}", if style.expanded { "on" } else { "off" });
                    }
                    Some(Meta::Timing) => {
                        style.timing = !style.timing;
                        println!("timing {}", if style.timing { "on" } else { "off" });
                    }
                    Some(Meta::Format(word)) => match Format::parse(&word) {
                        Ok(format) => style.format = format,
                        Err(failure) => show(Err(failure)),
                    },
                    Some(Meta::Tables) => {
                        show(query::tables(env, http, &mut out, org, false));
                    }
                    Some(Meta::Head(table, rows)) => {
                        show(query::head(env, http, &mut out, org, &table, rows, &style));
                    }
                    Some(Meta::Describe(table)) => {
                        show(query::describe(env, http, &mut out, org, &table, &style));
                    }
                    Some(Meta::Unknown(text)) => {
                        eprintln!("unknown command {text}; \\? lists them")
                    }
                }
                out.flush().ok();
            }
            Err(ReadlineError::Interrupted) => continue,
            Err(ReadlineError::Eof) => break,
            Err(error) => {
                eprintln!("terminal: {error}");
                return 1;
            }
        }
    }
    if let Some(path) = &history {
        editor.save_history(path).ok();
    }
    0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn meta_parses_both_dialects() {
        assert_eq!(meta("\\dt"), Some(Meta::Tables));
        assert_eq!(meta(".tables"), Some(Meta::Tables));
        assert_eq!(
            meta(".schema orders"),
            Some(Meta::Describe("orders".into()))
        );
        assert_eq!(meta("\\d"), Some(Meta::Unknown("\\d".into())));
        assert_eq!(meta("select 1;"), None);
        assert_eq!(meta("\\q"), Some(Meta::Quit));
        assert_eq!(meta("\\head t 5"), Some(Meta::Head("t".into(), Some(5))));
    }
}
