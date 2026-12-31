// SPDX-License-Identifier: Apache-2.0
//! `query`, `describe`, `tables`: one `POST /v1/orgs/{org}/statements` and its rendering.
//! The reply is `manifest.schema.columns`, `result.data_array` (row arrays) and `truncated`
//! (P12.43 D-ST6). A REST error body is `{code, message, hint}`.

use std::io::Write;
use std::time::Instant;

use comfy_table::presets::UTF8_FULL_CONDENSED;
use comfy_table::{Attribute, Cell, CellAlignment, ContentArrangement, Table};
use serde_json::{Value, json};

use crate::{Env, Failure, Http, Method, refused, request, send, usage};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Format {
    Table,
    Csv,
    Json,
    Ndjson,
}

impl Format {
    pub fn parse(word: &str) -> Result<Self, Failure> {
        match word {
            "table" => Ok(Self::Table),
            "csv" => Ok(Self::Csv),
            "json" => Ok(Self::Json),
            "ndjson" => Ok(Self::Ndjson),
            _ => Err(usage("--output must be table, csv, json or ndjson")),
        }
    }
}

pub struct Column {
    pub name: String,
    pub kind: String,
}

pub struct Answer {
    pub columns: Vec<Column>,
    pub rows: Vec<Vec<Value>>,
    pub truncated: bool,
    pub sources: Vec<String>,
    pub millis: u128,
}

/// Server text made safe for a terminal: control characters other than `\n` and `\t` become
/// `\u{..}` escapes, so a cell or message cannot drive the terminal.
pub fn visible(text: &str) -> String {
    text.chars()
        .map(|c| match c {
            '\n' | '\t' => c.to_string(),
            c if c.is_control() => c.escape_unicode().to_string(),
            c => c.to_string(),
        })
        .collect()
}

/// A REST error body as one readable block, or the raw body when it is not one.
/// The refusal as one message. `org` is the org used, or empty; an `internal` refusal names it.
pub fn failure_text(status: u16, body: &str, org: &str) -> String {
    visible(&failure_body(status, body, org))
}

fn failure_body(status: u16, body: &str, org: &str) -> String {
    let Ok(value) = serde_json::from_str::<Value>(body) else {
        return format!("HTTP {status}: {}", body.trim());
    };
    let Some(message) = value["message"].as_str() else {
        return format!("HTTP {status}: {}", body.trim());
    };
    let code = value["code"].as_str().unwrap_or("error");
    let mut text = format!("{code}: {message}");
    if let Some(hint) = value["hint"].as_str() {
        text.push_str(&format!("\nhint: {hint}"));
    }
    if code == "internal" {
        let used = if org.is_empty() {
            String::new()
        } else {
            format!(" (org: {org})")
        };
        text.push_str(&format!("\nsee the controller log for this request{used}"));
    }
    text
}

pub fn run_statement(
    env: &Env,
    http: &dyn Http,
    org: &str,
    sql: &str,
    row_limit: Option<u64>,
) -> Result<Answer, Failure> {
    let mut body = json!({ "statement": sql });
    if let Some(limit) = row_limit {
        body["row_limit"] = json!(limit);
    }
    let request = request(
        env,
        Method::POST,
        &[org, "statements"],
        None,
        Some(body.to_string()),
    )?;
    let started = Instant::now();
    let reply = send(http, request)?;
    let millis = started.elapsed().as_millis();
    if reply.status != 200 {
        return Err(crate::server_refusal(reply.status, &reply.body, org));
    }
    let value: Value = serde_json::from_str(&reply.body)
        .map_err(|error| refused(format!("unreadable reply: {error}")))?;
    answer(&value, millis)
}

fn answer(value: &Value, millis: u128) -> Result<Answer, Failure> {
    let columns = value["manifest"]["schema"]["columns"]
        .as_array()
        .ok_or_else(|| refused("reply has no manifest.schema.columns"))?
        .iter()
        .map(|column| Column {
            name: column["name"].as_str().unwrap_or_default().to_owned(),
            kind: column["type"]
                .as_str()
                .or_else(|| column["type_name"].as_str())
                .unwrap_or_default()
                .to_owned(),
        })
        .collect();
    let rows = value["result"]["data_array"]
        .as_array()
        .map(|rows| {
            rows.iter()
                .filter_map(|row| row.as_array().cloned())
                .collect()
        })
        .unwrap_or_default();
    let sources = value["manifest"]["sources"]
        .as_array()
        .map(|sources| {
            sources
                .iter()
                .map(|source| {
                    let field = |key: &str| source[key].as_str().unwrap_or("?");
                    format!("{} on {}", field("table"), field("engine"))
                })
                .collect()
        })
        .unwrap_or_default();
    Ok(Answer {
        columns,
        rows,
        truncated: value["manifest"]["truncated"].as_bool().unwrap_or(false),
        sources,
        millis,
    })
}

fn is_number(kind: &str) -> bool {
    let kind = kind.to_ascii_lowercase();
    [
        "int", "long", "short", "byte", "float", "double", "decimal", "numeric", "real",
    ]
    .iter()
    .any(|word| kind.contains(word))
}

fn cell_text(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_owned(),
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

fn grid(answer: &Answer, color: bool) -> Table {
    let mut table = Table::new();
    table
        .load_preset(UTF8_FULL_CONDENSED)
        .set_content_arrangement(ContentArrangement::Dynamic);
    if !color {
        table.force_no_tty();
    }
    let header = answer.columns.iter().map(|column| {
        let mut cell = Cell::new(visible(&format!("{}\n{}", column.name, column.kind)))
            .set_alignment(CellAlignment::Left);
        if color {
            cell = cell.add_attribute(Attribute::Bold);
        }
        cell
    });
    table.set_header(header);
    for row in &answer.rows {
        let cells = answer.columns.iter().enumerate().map(|(index, column)| {
            let value = row.get(index).unwrap_or(&Value::Null);
            let mut cell = Cell::new(visible(&cell_text(value)));
            if is_number(&column.kind) {
                cell = cell.set_alignment(CellAlignment::Right);
            }
            if color && value.is_null() {
                cell = cell.add_attribute(Attribute::Dim);
            }
            cell
        });
        table.add_row(cells);
    }
    table
}

/// `\x`: one block per row, column names down the left.
fn expanded(answer: &Answer) -> String {
    let width = answer
        .columns
        .iter()
        .map(|c| c.name.chars().count())
        .max()
        .unwrap_or(0);
    let mut text = String::new();
    for (number, row) in answer.rows.iter().enumerate() {
        text.push_str(&format!("-[ RECORD {} ]\n", number + 1));
        for (index, column) in answer.columns.iter().enumerate() {
            let value = row.get(index).unwrap_or(&Value::Null);
            text.push_str(&format!(
                "{:<width$} | {}\n",
                visible(&column.name),
                visible(&cell_text(value))
            ));
        }
    }
    text
}

fn csv_field(text: &str) -> String {
    if text.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", text.replace('"', "\"\""))
    } else {
        text.to_owned()
    }
}

fn row_object(answer: &Answer, row: &[Value]) -> Value {
    let mut object = serde_json::Map::new();
    for (index, column) in answer.columns.iter().enumerate() {
        object.insert(
            column.name.clone(),
            row.get(index).cloned().unwrap_or(Value::Null),
        );
    }
    Value::Object(object)
}

pub struct Style {
    pub format: Format,
    pub color: bool,
    pub expanded: bool,
    pub timing: bool,
}

/// Prints the answer. The table form ends with a footer; the machine forms print data only.
pub fn print(out: &mut dyn Write, answer: &Answer, style: &Style) {
    match style.format {
        Format::Table => {
            if style.expanded {
                write!(out, "{}", expanded(answer)).ok();
            } else if !answer.columns.is_empty() {
                writeln!(out, "{}", grid(answer, style.color)).ok();
            }
            let count = answer.rows.len();
            let mut footer = format!("{count} row{}", if count == 1 { "" } else { "s" });
            if answer.truncated {
                footer.push_str(" (truncated: raise --limit or add LIMIT)");
            }
            if style.timing {
                footer.push_str(&format!(" · {} ms", answer.millis));
            }
            writeln!(out, "{footer}").ok();
        }
        Format::Csv => {
            let names: Vec<String> = answer.columns.iter().map(|c| csv_field(&c.name)).collect();
            writeln!(out, "{}", names.join(",")).ok();
            for row in &answer.rows {
                let cells: Vec<String> = row
                    .iter()
                    .map(|value| {
                        if value.is_null() {
                            String::new()
                        } else {
                            csv_field(&cell_text(value))
                        }
                    })
                    .collect();
                writeln!(out, "{}", cells.join(",")).ok();
            }
        }
        Format::Json => {
            let rows: Vec<Value> = answer
                .rows
                .iter()
                .map(|row| row_object(answer, row))
                .collect();
            writeln!(out, "{}", Value::Array(rows)).ok();
        }
        Format::Ndjson => {
            for row in &answer.rows {
                writeln!(out, "{}", row_object(answer, row)).ok();
            }
        }
    }
}

/// A name that is safe to quote: letters, digits and `_`.
pub fn table_name(name: &str) -> Result<&str, Failure> {
    let ok = !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if ok {
        Ok(name)
    } else {
        Err(usage("table name: letters, digits and _ only"))
    }
}

pub const HEAD_ROWS: u64 = 10;

/// The first rows of a table: `SELECT * … LIMIT n`.
pub fn head(
    env: &Env,
    http: &dyn Http,
    out: &mut dyn Write,
    org: &str,
    name: &str,
    rows: Option<u64>,
    style: &Style,
) -> Result<(), Failure> {
    let rows = rows.unwrap_or(HEAD_ROWS);
    let sql = format!("SELECT * FROM \"{}\" LIMIT {rows}", table_name(name)?);
    print(
        out,
        &run_statement(env, http, org, &sql, Some(rows))?,
        style,
    );
    Ok(())
}

/// Columns and types of one table, read as a zero-row `SELECT` so the server stays the authority.
pub fn describe(
    env: &Env,
    http: &dyn Http,
    out: &mut dyn Write,
    org: &str,
    name: &str,
    style: &Style,
) -> Result<(), Failure> {
    let name = table_name(name)?;
    let probe = match run_statement(
        env,
        http,
        org,
        &format!("SELECT * FROM \"{name}\" LIMIT 0"),
        Some(1),
    ) {
        Ok(probe) => probe,
        Err(missing) if missing.code.as_deref() == Some("not_found") => {
            // Not a table; a function of that name has arguments to show instead.
            let function = crate::r#gen::list(env, http, org, "functions")
                .ok()
                .and_then(|functions| functions.into_iter().find(|f| f["name"] == name));
            return match function {
                Some(function) => {
                    describe_function(out, &function, style);
                    Ok(())
                }
                None => Err(missing),
            };
        }
        Err(failure) => return Err(failure),
    };
    let rows = probe
        .columns
        .iter()
        .map(|column| {
            vec![
                Value::String(column.name.clone()),
                Value::String(column.kind.clone()),
            ]
        })
        .collect();
    let shown = Answer {
        columns: vec![
            Column {
                name: "column".into(),
                kind: "name".into(),
            },
            Column {
                name: "type".into(),
                kind: "type".into(),
            },
        ],
        rows,
        truncated: false,
        sources: probe.sources.clone(),
        millis: probe.millis,
    };
    print(out, &shown, style);
    if style.format == Format::Table && !probe.sources.is_empty() {
        writeln!(out, "served by {}", visible(&probe.sources.join(", "))).ok();
    }
    Ok(())
}

/// Arguments, and what the function returns, from one entry of the function list.
fn describe_function(out: &mut dyn Write, function: &Value, style: &Style) {
    let column = |name: &str| Column {
        name: name.into(),
        kind: "name".into(),
    };
    let rows = function["params"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|param| {
            let default = if param["has_default"] == true {
                "yes"
            } else {
                "no"
            };
            vec![
                param["name"].clone(),
                param["type"].clone(),
                Value::String(default.into()),
            ]
        })
        .collect();
    let shown = Answer {
        columns: vec![column("argument"), column("type"), column("has_default")],
        rows,
        truncated: false,
        sources: Vec::new(),
        millis: 0,
    };
    print(
        out,
        &shown,
        &Style {
            timing: false,
            ..*style
        },
    );
    if style.format == Format::Table {
        let returns = &function["returns"];
        let returns = match returns["type"].as_str() {
            Some(ty) => ty.to_owned(),
            None => returns["columns"].as_array().map_or_else(
                || returns["kind"].as_str().unwrap_or_default().to_owned(),
                |columns| {
                    let named: Vec<String> = columns
                        .iter()
                        .map(|c| {
                            let text = |key: &str| c[key].as_str().unwrap_or_default();
                            format!("{} {}", text("name"), text("type"))
                        })
                        .collect();
                    format!("rows ({})", named.join(", "))
                },
            ),
        };
        writeln!(out, "function, returns {}", visible(&returns)).ok();
    }
}

pub struct Opts {
    pub org: Option<String>,
    pub format: Option<Format>,
    pub limit: Option<u64>,
    pub file: Option<String>,
    pub expanded: bool,
    pub positional: Vec<String>,
}

pub fn opts(rest: &[String]) -> Result<Opts, Failure> {
    let mut opts = Opts {
        org: None,
        format: None,
        limit: None,
        file: None,
        expanded: false,
        positional: Vec::new(),
    };
    let mut words = rest.iter();
    while let Some(word) = words.next() {
        let mut value = |flag: &str| {
            words
                .next()
                .cloned()
                .ok_or_else(|| usage(format!("{flag} needs a value")))
        };
        match word.as_str() {
            "--org" => opts.org = Some(value("--org")?),
            "--output" | "-o" => opts.format = Some(Format::parse(&value("--output")?)?),
            "--limit" | "-n" => {
                let text = value("--limit")?;
                opts.limit = Some(text.parse().map_err(|_| usage("--limit needs a number"))?);
            }
            "-f" | "--file" => opts.file = Some(value("--file")?),
            "-x" | "--expanded" => opts.expanded = true,
            flag if flag.starts_with('-') && flag != "-" => {
                return Err(usage(format!("unknown flag {flag}")));
            }
            _ => opts.positional.push(word.clone()),
        }
    }
    Ok(opts)
}

/// SQL from `-f <file>` (`-` is stdin) or the positional words.
fn sql_text(opts: &Opts) -> Result<String, Failure> {
    let text = match opts.file.as_deref() {
        Some("-") => std::io::read_to_string(std::io::stdin()).map_err(|e| usage(e.to_string()))?,
        Some(path) => std::fs::read_to_string(path).map_err(|e| usage(format!("{path}: {e}")))?,
        None => opts.positional.join(" "),
    };
    if text.trim().is_empty() {
        return Err(usage(
            "usage: stair query \"<sql>\" | -f <file|-> [--org o] [--output table|csv|json|ndjson] [--limit n] [-x]",
        ));
    }
    Ok(text)
}

pub fn style(opts: &Opts, console: &dyn crate::Console) -> Style {
    let tty = console.stdout_is_terminal();
    Style {
        format: opts
            .format
            .unwrap_or(if tty { Format::Table } else { Format::Csv }),
        color: tty,
        expanded: opts.expanded,
        timing: true,
    }
}

/// `query`, `describe` and `tables`.
#[allow(clippy::too_many_arguments)]
pub fn command(
    verb: &str,
    rest: &[String],
    env: &dyn Fn(&str) -> Option<String>,
    dir: &std::path::Path,
    out: &mut dyn Write,
    http: &dyn Http,
    console: &dyn crate::Console,
    as_json: bool,
) -> Result<(), Failure> {
    let mut opts = opts(rest)?;
    if as_json {
        if opts.format.is_some_and(|format| format != Format::Json) {
            return Err(usage("--json and --output say different things: give one"));
        }
        opts.format = Some(Format::Json);
    }
    let org = crate::work::Workdir::new(dir).org(opts.org.as_deref(), env)?;
    // A server with auth off needs no token for statements; org routes still do.
    let conn = match crate::connect(env) {
        Ok(conn) => conn,
        Err(_) if env("STAIR_TOKEN").is_none() && env("STAIR_URL").is_some() => Env {
            url: env("STAIR_URL").unwrap_or_default(),
            token: String::new(),
            by: "stair-cli".into(),
        },
        Err(failure) => return Err(failure),
    };
    let style = style(&opts, console);
    match verb {
        "query" => {
            let answer = run_statement(&conn, http, &org, &sql_text(&opts)?, opts.limit)?;
            print(out, &answer, &style);
            Ok(())
        }
        "head" => match opts.positional.as_slice() {
            [name] => head(&conn, http, out, &org, name, opts.limit, &style),
            _ => Err(usage(
                "usage: stair head <table> [-n rows] [--org o] [--output f] [-x]",
            )),
        },
        "describe" => match opts.positional.as_slice() {
            [name] => describe(&conn, http, out, &org, name, &style),
            _ => Err(usage(
                "usage: stair describe <table|function> [--org o] [--output f]",
            )),
        },
        _ => tables(&conn, http, out, &org, as_json),
    }
}

/// `tables`: the org's tables.
///
/// The live state is an admin route. A member or an API key is refused it, and gets the data
/// route's list instead: the tables it may read.
pub fn tables(
    env: &Env,
    http: &dyn Http,
    out: &mut dyn Write,
    org: &str,
    as_json: bool,
) -> Result<(), Failure> {
    let reply = send(
        http,
        request(env, Method::GET, &[org, "state"], None, None)?,
    )?;
    if matches!(reply.status, 401 | 403) {
        return readable_tables(env, http, out, org, as_json);
    }
    let state = crate::json(&crate::succeeded(reply, org)?.body)?;
    let listed = crate::json(
        &crate::succeeded(
            send(
                http,
                request(env, Method::GET, &[org, "tables"], None, None)?,
            )?,
            org,
        )?
        .body,
    )?;
    let mut rows = crate::rows(&state, "rows").to_vec();
    for row in &mut rows {
        // The Table API list computes the warnings; the state rows do not carry them.
        let entry = listed
            .as_array()
            .into_iter()
            .flatten()
            .find(|entry| entry["name"] == row["name"]);
        if let (Some(entry), "table") = (entry, row["kind"].as_str().unwrap_or_default()) {
            row["warnings"] = entry["warnings"].clone();
        }
    }
    if as_json {
        rows.retain(|row| row["kind"] == "table");
        writeln!(out, "{}", Value::Array(rows)).ok();
    } else {
        write!(out, "{}", crate::render::state(&rows, Some("table"))).ok();
    }
    Ok(())
}

/// The rows of `GET …/tables`; DETAIL is the engine kind, and STATE is not known here.
fn readable_tables(
    env: &Env,
    http: &dyn Http,
    out: &mut dyn Write,
    org: &str,
    as_json: bool,
) -> Result<(), Failure> {
    let rows: Vec<Value> = crate::r#gen::list(env, http, org, "tables")?
        .iter()
        .map(|entry| {
            json!({
                "kind": "table", "name": entry["name"], "detail": entry["kind"],
                "warnings": entry["warnings"],
            })
        })
        .collect();
    if as_json {
        writeln!(out, "{}", Value::Array(rows)).ok();
    } else {
        write!(out, "{}", crate::render::state(&rows, None)).ok();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Answer {
        answer(
            &json!({
                "manifest": {"schema": {"columns": [
                    {"name": "id", "type": "BIGINT"}, {"name": "note", "type": "STRING"}]},
                    "truncated": true,
                    "sources": [{"table": "t", "engine": "postgres"}]},
                "result": {"data_array": [[1, "a,b"], [2, null]]}
            }),
            7,
        )
        .ok()
        .unwrap()
    }

    fn render(format: Format) -> String {
        let mut out = Vec::new();
        let style = Style {
            format,
            color: false,
            expanded: false,
            timing: false,
        };
        print(&mut out, &sample(), &style);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn visible_escapes_control_characters_but_keeps_newline_and_tab() {
        assert_eq!(visible("a\x1b[2Jb\n\tc"), "a\\u{1b}[2Jb\n\tc");
    }

    #[test]
    fn csv_quotes_and_blanks_null() {
        assert_eq!(render(Format::Csv), "id,note\n1,\"a,b\"\n2,\n");
    }

    #[test]
    fn ndjson_one_object_per_row() {
        assert_eq!(
            render(Format::Ndjson),
            "{\"id\":1,\"note\":\"a,b\"}\n{\"id\":2,\"note\":null}\n"
        );
    }

    #[test]
    fn table_has_types_null_and_truncation_footer() {
        let text = render(Format::Table);
        assert!(text.contains("BIGINT") && text.contains("NULL"));
        assert!(text.contains("2 rows (truncated"));
    }

    #[test]
    fn rest_error_shows_code_message_and_hint() {
        let body =
            r#"{"code":"invalid_filter","message":"The query is invalid.","hint":"Name a table."}"#;
        assert_eq!(
            failure_text(400, body, ""),
            "invalid_filter: The query is invalid.\nhint: Name a table."
        );
        assert_eq!(
            failure_text(502, "bad gateway", ""),
            "HTTP 502: bad gateway"
        );
    }

    #[test]
    fn table_name_rejects_quotes() {
        assert!(table_name("orders_2").is_ok());
        assert!(table_name("a\"; drop").is_err());
    }
}
