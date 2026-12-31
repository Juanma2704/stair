// SPDX-License-Identifier: Apache-2.0
//! `add` and `remove`: entries of the working file, changed locally and never sent (OC-L8).
//! Where an entry lives is `stair_org::kinds`; the CLI knows only the four typed key names.

use std::io::Read;

use serde_json::{Map, Value};
use stair_org::kinds::{self, Kind};

use crate::work::Workdir;
use crate::{Failure, refused, usage};

const ADD_USAGE: &str = "usage: stair config add <kind> <name> [\"<sql>\"] [--set path=value]... \
     [--spec <object>|-] [--returns <json>] [--params <json>] [--volatility <text>] [--replace]";

/// Adds one entry to the working file. A missing file starts as `{}`.
pub fn add(work: &Workdir, org: &str, args: &[String]) -> Result<(), Failure> {
    let add = Add::parse(args)?;
    let mut doc = match work.read(org)? {
        Some(text) => parse_doc(&text)?,
        None => Value::Object(Map::new()),
    };
    let entry = add.entry()?;
    let put = if add.replace {
        kinds::replace
    } else {
        kinds::add
    };
    put(&mut doc, add.kind, &add.name, entry).map_err(|error| refused(error.to_string()))?;
    work.write_file(org, &render(&doc)?)
}

/// Removes one entry from the working file.
pub fn remove(work: &Workdir, org: &str, kind: Kind, name: &str) -> Result<(), Failure> {
    let Some(text) = work.read(org)? else {
        return Err(refused(format!(
            "no working file for {org}: run `stair link {org}`"
        )));
    };
    let mut doc = parse_doc(&text)?;
    kinds::remove(&mut doc, kind, name).map_err(|error| refused(error.to_string()))?;
    work.write_file(org, &render(&doc)?)
}

/// The kind word of a CLI argument, or the usage text that lists the valid ones.
pub fn kind_of(word: &str) -> Result<Kind, Failure> {
    Kind::parse(word).ok_or_else(|| usage(format!("unknown kind `{word}`: {}", kind_words())))
}

fn kind_words() -> String {
    Kind::ALL.map(Kind::word).join(", ")
}

struct Add {
    kind: Kind,
    name: String,
    sql: Option<String>,
    sets: Vec<(String, String)>,
    json: Option<String>,
    returns: Option<String>,
    params: Option<String>,
    volatility: Option<String>,
    replace: bool,
}

impl Add {
    fn parse(args: &[String]) -> Result<Self, Failure> {
        let mut positional = Vec::new();
        let mut parsed = Self {
            kind: Kind::Source,
            name: String::new(),
            sql: None,
            sets: Vec::new(),
            json: None,
            returns: None,
            params: None,
            volatility: None,
            replace: false,
        };
        let mut tokens = args.iter().map(String::as_str);
        while let Some(token) = tokens.next() {
            match token {
                "--set" => {
                    let text = value(&mut tokens, token)?;
                    let (path, value) = text
                        .split_once('=')
                        .ok_or_else(|| usage("--set needs path=value"))?;
                    parsed.sets.push((path.to_owned(), value.to_owned()));
                }
                "--replace" => parsed.replace = true,
                "--spec" => parsed.json = Some(value(&mut tokens, token)?.to_owned()),
                "--returns" => parsed.returns = Some(value(&mut tokens, token)?.to_owned()),
                "--params" => parsed.params = Some(value(&mut tokens, token)?.to_owned()),
                "--volatility" => {
                    parsed.volatility = Some(value(&mut tokens, token)?.to_owned());
                }
                _ if token.starts_with("--") => return Err(usage(ADD_USAGE)),
                _ => positional.push(token.to_owned()),
            }
        }
        let mut positional = positional.into_iter();
        let kind = positional.next().ok_or_else(|| usage(ADD_USAGE))?;
        parsed.kind = kind_of(&kind)?;
        parsed.name = positional.next().ok_or_else(|| usage(ADD_USAGE))?;
        if parsed.kind == Kind::Function {
            parsed.sql =
                Some(positional.next().ok_or_else(|| {
                    usage("add function needs the SQL body as the third argument")
                })?);
        }
        if positional.next().is_some() {
            return Err(usage(ADD_USAGE));
        }
        let typed =
            parsed.returns.is_some() || parsed.params.is_some() || parsed.volatility.is_some();
        if typed && parsed.kind != Kind::Function {
            return Err(usage(
                "--returns, --params and --volatility apply to function only",
            ));
        }
        Ok(parsed)
    }

    /// The entry as a JSON value: typed function keys first, then `--set`, then `--spec`.
    fn entry(&self) -> Result<Value, Failure> {
        let mut entry = Map::new();
        if let Some(sql) = &self.sql {
            entry.insert("sql".to_owned(), Value::String(sql.clone()));
        }
        if let Some(text) = &self.returns {
            entry.insert("returns".to_owned(), json_text("--returns", text)?);
        }
        if let Some(text) = &self.params {
            entry.insert("params".to_owned(), json_text("--params", text)?);
        }
        if let Some(text) = &self.volatility {
            entry.insert("volatility".to_owned(), Value::String(text.clone()));
        }
        let mut entry = Value::Object(entry);
        for (path, text) in &self.sets {
            place(&mut entry, &steps(path)?, scalar(text))
                .map_err(|reason| usage(format!("--set {path}: {reason}")))?;
        }
        if let Some(text) = &self.json {
            let object = object_of(&json_text("--spec", &read_source(text)?)?)?;
            if let Value::Object(map) = &mut entry {
                map.extend(object);
            }
        }
        Ok(entry)
    }
}

fn value<'a>(tokens: &mut impl Iterator<Item = &'a str>, flag: &str) -> Result<&'a str, Failure> {
    tokens
        .next()
        .ok_or_else(|| usage(format!("{flag} needs a value")))
}

/// `-` reads standard input; any other text is itself.
fn read_source(text: &str) -> Result<String, Failure> {
    if text != "-" {
        return Ok(text.to_owned());
    }
    let mut buffer = String::new();
    std::io::stdin()
        .read_to_string(&mut buffer)
        .map_err(|error| usage(format!("standard input: {error}")))?;
    Ok(buffer)
}

fn json_text(flag: &str, text: &str) -> Result<Value, Failure> {
    serde_json::from_str(text).map_err(|_| usage(format!("{flag} is not JSON")))
}

fn object_of(value: &Value) -> Result<Map<String, Value>, Failure> {
    value
        .as_object()
        .cloned()
        .ok_or_else(|| usage("--spec must be a JSON object"))
}

/// A `--set` value: JSON when it parses as JSON, else the text as a string.
fn scalar(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.to_owned()))
}

enum Step {
    Key(String),
    Index(usize),
}

/// `a.b[0].c` as steps. A name, then any number of `[index]`.
fn steps(path: &str) -> Result<Vec<Step>, Failure> {
    let mut out = Vec::new();
    for part in path.split('.') {
        let (name, mut rest) = match part.find('[') {
            Some(at) => (&part[..at], &part[at..]),
            None => (part, ""),
        };
        if name.is_empty() {
            return Err(usage(format!("--set {path}: empty name")));
        }
        out.push(Step::Key(name.to_owned()));
        while let Some(after) = rest.strip_prefix('[') {
            let (digits, tail) = after
                .split_once(']')
                .ok_or_else(|| usage(format!("--set {path}: unclosed [")))?;
            let index = digits
                .parse::<usize>()
                .map_err(|_| usage(format!("--set {path}: index is not a number")))?;
            out.push(Step::Index(index));
            rest = tail;
        }
        if !rest.is_empty() {
            return Err(usage(format!("--set {path}: unexpected text after ]")));
        }
    }
    Ok(out)
}

/// Writes `value` at `steps` below `node`. Missing objects and lists are created.
fn place(node: &mut Value, steps: &[Step], value: Value) -> Result<(), &'static str> {
    let Some((step, rest)) = steps.split_first() else {
        *node = value;
        return Ok(());
    };
    match step {
        Step::Key(key) => {
            if node.is_null() {
                *node = Value::Object(Map::new());
            }
            let map = node
                .as_object_mut()
                .ok_or("the value here is not an object")?;
            place(map.entry(key.clone()).or_insert(Value::Null), rest, value)
        }
        Step::Index(index) => {
            if node.is_null() {
                *node = Value::Array(Vec::new());
            }
            let items = node.as_array_mut().ok_or("the value here is not a list")?;
            if items.len() <= *index {
                items.resize(index + 1, Value::Null);
            }
            place(&mut items[*index], rest, value)
        }
    }
}

fn parse_doc(text: &str) -> Result<Value, Failure> {
    serde_json::from_str(text)
        .map_err(|error| refused(format!("working file is not JSON: {error}")))
}

/// Indented JSON with key order kept, and a final newline.
fn render(doc: &Value) -> Result<String, Failure> {
    serde_json::to_string_pretty(doc)
        .map(|text| format!("{text}\n"))
        .map_err(|error| refused(error.to_string()))
}
