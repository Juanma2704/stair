// SPDX-License-Identifier: Apache-2.0
//! Text output of `plan`, `ls` and `runs get`. The JSON forms are the server's bodies, printed as they come.

use serde_json::Value;

use crate::query::visible;

/// How many rows of a plan do each thing.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Summary {
    pub create: usize,
    pub change: usize,
    pub retire: usize,
    pub refused: usize,
}

/// One line per change, then the count. `changes` is the plan reply's array.
pub fn plan(changes: &[Value]) -> (String, Summary) {
    let mut summary = Summary::default();
    let mut lines = String::new();
    for change in changes {
        let field = |key: &str| change[key].as_str().unwrap_or_default();
        let symbol = match field("action") {
            "create" => {
                summary.create += 1;
                "+"
            }
            "change" => {
                summary.change += 1;
                "~"
            }
            "retire" => {
                summary.retire += 1;
                "-"
            }
            "refused" => {
                summary.refused += 1;
                "!"
            }
            _ => "=",
        };
        lines.push_str(&format!("{symbol} {} {}", field("kind"), field("name")));
        if !field("detail").is_empty() {
            lines.push_str(&format!(": {}", field("detail")));
        }
        lines.push('\n');
    }
    lines.push_str(&format!(
        "Plan: {} to create, {} to change, {} to retire.\n",
        summary.create, summary.change, summary.retire
    ));
    (lines, summary)
}

/// A table with each column as wide as its widest cell.
pub fn table(headers: &[&str], rows: &[Vec<String>]) -> String {
    let mut widths: Vec<usize> = headers.iter().map(|header| header.len()).collect();
    for row in rows {
        for (width, cell) in widths.iter_mut().zip(row) {
            *width = (*width).max(cell.len());
        }
    }
    let mut out = line(headers.iter().copied(), &widths);
    for row in rows {
        out.push_str(&line(row.iter().map(String::as_str), &widths));
    }
    out
}

fn line<'a>(cells: impl Iterator<Item = &'a str>, widths: &[usize]) -> String {
    let padded: Vec<String> = cells
        .zip(widths)
        .map(|(cell, &width)| format!("{cell:<width$}"))
        .collect();
    format!("{}\n", padded.join("  ").trim_end())
}

/// The `KIND NAME STATE DETAIL` rows of a state reply, optionally one kind. A row with
/// `warnings` carries each message as a badge in DETAIL and each hint on the line below.
pub fn state(rows: &[Value], kind: Option<&str>) -> String {
    let shown: Vec<&Value> = rows
        .iter()
        .filter(|row| kind.is_none_or(|kind| row["kind"].as_str() == Some(kind)))
        .collect();
    let cells: Vec<Vec<String>> = shown
        .iter()
        .map(|row| {
            let mut cells: Vec<String> = ["kind", "name", "state", "detail"]
                .iter()
                .map(|key| row[*key].as_str().unwrap_or_default().to_owned())
                .collect();
            for warning in warnings(row) {
                let badge = format!("[{}]", warning["message"].as_str().unwrap_or_default());
                cells[3] = format!("{} {badge}", cells[3]).trim_start().to_owned();
            }
            cells
        })
        .collect();
    let rendered = table(&["KIND", "NAME", "STATE", "DETAIL"], &cells);
    let mut lines = rendered.lines();
    let mut out = format!("{}\n", lines.next().unwrap_or_default());
    for (line, row) in lines.zip(&shown) {
        out.push_str(line);
        out.push('\n');
        out.push_str(&hint_lines(row));
    }
    out
}

/// One run: what it is and how it ended, then a line for each view of a pipeline and, under a
/// view, for each synced table that it fills. `run` is the reply of `GET …/runs/{id}`.
pub fn run(run: &Value) -> String {
    let field = |key: &str| run[key].as_str().unwrap_or_default();
    let mut out = format!(
        "{} {}: {}\n",
        field("kind"),
        visible(field("name")),
        field("status")
    );
    let mut say = |label: &str, text: &str| {
        if !text.is_empty() {
            out.push_str(&format!("{label:<12}{}\n", visible(text)));
        }
    };
    say("id", field("id"));
    say(
        "cause",
        format!("{} {}", field("cause"), field("caused_by")).trim_end(),
    );
    say("asked by", field("asked_by"));
    say("attempts", &run["attempts"].to_string());
    say("due", field("due_at"));
    say("started", field("started_at"));
    say("finished", field("finished_at"));
    let error = &run["error"];
    let text = |key: &str| error[key].as_str().unwrap_or_default();
    say(
        "error",
        format!("{} {}", text("code"), text("detail")).trim_end(),
    );
    if let args @ Value::Object(_) = &run["args"] {
        say("args", &args.to_string());
    }
    let list = |value: &Value| value.as_array().cloned().unwrap_or_default();
    let rows: Vec<Vec<String>> = list(&run["views"])
        .iter()
        .flat_map(|view| {
            let syncs = list(&view["syncs"]);
            std::iter::once(refresh_cells("", "view", view)).chain(
                syncs
                    .iter()
                    .map(|sync| refresh_cells("  -> ", "table", sync))
                    .collect::<Vec<_>>(),
            )
        })
        .collect();
    let mut widths = [0; 4];
    for row in &rows {
        for (width, cell) in widths.iter_mut().zip(row) {
            *width = (*width).max(cell.len());
        }
    }
    for row in &rows {
        out.push_str(&line(row.iter().map(String::as_str), &widths));
    }
    out
}

/// Name, status, tries, then the error code or else the rows of one refresh.
fn refresh_cells(indent: &str, name: &str, refresh: &Value) -> Vec<String> {
    let text = |value: &Value| visible(value.as_str().unwrap_or_default());
    let tries = refresh["tries"].as_u64().unwrap_or_default();
    let end = match (&refresh["error"]["code"], refresh["rows"].as_u64()) {
        (code @ Value::String(_), _) => text(code),
        (_, Some(rows)) => format!("{} {}", grouped(rows), plural(rows, "row", "rows")),
        _ => String::new(),
    };
    vec![
        format!("{indent}{}", text(&refresh[name])),
        text(&refresh["status"]),
        format!("{tries} {}", plural(tries, "try", "tries")),
        end,
    ]
}

fn plural(count: u64, one: &'static str, many: &'static str) -> &'static str {
    if count == 1 { one } else { many }
}

/// `48210` as `48,210`.
fn grouped(number: u64) -> String {
    let digits = number.to_string();
    let mut out = String::new();
    for (at, digit) in digits.chars().enumerate() {
        if at > 0 && (digits.len() - at).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

/// Each table of an apply reply that has warnings: its name, the message, then the hint.
pub fn apply_warnings(body: &str) -> String {
    let Ok(reply) = serde_json::from_str::<Value>(body) else {
        return String::new();
    };
    reply["tables"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|table| {
            let name = table["name"].as_str().unwrap_or_default();
            warnings(table).iter().map(move |w| {
                format!(
                    "{name}: {}\n  hint: {}\n",
                    w["message"].as_str().unwrap_or_default(),
                    w["hint"].as_str().unwrap_or_default(),
                )
            })
        })
        .collect()
}

fn warnings(row: &Value) -> &[Value] {
    row["warnings"].as_array().map_or(&[], Vec::as_slice)
}

/// One `  hint: ...` line per warning of `row`.
fn hint_lines(row: &Value) -> String {
    warnings(row)
        .iter()
        .map(|w| format!("  hint: {}\n", w["hint"].as_str().unwrap_or_default()))
        .collect()
}

#[cfg(test)]
mod keyless_tests {
    use super::*;

    #[test]
    fn keyless_apply_prints_each_warning_under_its_table() {
        let body = r#"{"tables":[
          {"name":"logs","warnings":[{"code":"no_key","message":"m","hint":"h"}]},
          {"name":"orders","warnings":[]}]}"#;
        assert_eq!(apply_warnings(body), "logs: m\n  hint: h\n");
        assert_eq!(apply_warnings("not json"), "");
    }
}
