// SPDX-License-Identifier: Apache-2.0
//! PostgREST query string to [`stair_table::Query`].

use stair_table::{
    CmpKind, Expr, IsValue, Logic, Method, Nulls, Op, OrderItem, Query, QueryFault, Refusal,
    SelectItem, TableError,
};
use stair_wire::Operator;

use super::error::{excluded, plain};

pub struct QueryLimits {
    pub max_depth: u8,
}

impl Default for QueryLimits {
    fn default() -> Self {
        Self { max_depth: 3 }
    }
}

pub fn parse_query(raw: &str, method: Method, limits: &QueryLimits) -> Result<Query, Refusal> {
    parse_inner(raw, method, limits).map_err(plain)
}

fn parse_inner(raw: &str, method: Method, limits: &QueryLimits) -> Result<Query, TableError> {
    let mut query = Query::empty();
    let mut seen_once: Vec<String> = Vec::new();
    for segment in raw.split('&') {
        if segment.is_empty() {
            continue;
        }
        let Some((key_raw, value_raw)) = segment.split_once('=') else {
            return Err(malformed(0));
        };
        let key = decode_component(key_raw);
        let value = decode_component(value_raw);
        // Postgres text cannot hold NUL: a permanent 400 here, not a retryable 503 later.
        if let Some(at) = value.find('\0') {
            return Err(malformed(at));
        }
        if matches!(
            key.as_str(),
            "select" | "order" | "limit" | "offset" | "on_conflict"
        ) {
            if seen_once.contains(&key) {
                return Err(malformed(0));
            }
            seen_once.push(key.clone());
        }
        match key.as_str() {
            "select" => query.select = Some(parse_select(&value)?),
            "order" => query.order = parse_order(&value)?,
            "limit" => query.page.limit = Some(parse_bound(&value, "limit")?),
            "offset" => query.page.offset = parse_bound(&value, "offset")?,
            "on_conflict" => query.on_conflict = Some(parse_fields(&value)?),
            "and" | "or" | "not.and" | "not.or" => {
                let logic = if key.ends_with("and") {
                    Logic::And
                } else {
                    Logic::Or
                };
                query.filter.push(parse_logic(
                    &value,
                    key.starts_with("not."),
                    logic,
                    limits.max_depth,
                )?);
            }
            "columns" => return Err(excluded()),
            other => {
                if other.contains("->") || other.contains('.') {
                    return Err(excluded());
                }
                let column = parse_field_token(other)?;
                query.filter.push(parse_filter(column, &value)?);
            }
        }
    }
    if matches!(method, Method::Patch | Method::Delete)
        && (!query.order.is_empty() || query.page.limit.is_some() || query.page.offset != 0)
    {
        return Err(excluded());
    }
    if query.on_conflict.is_some() && method != Method::Post {
        return Err(excluded());
    }
    Ok(query)
}

/// A `GET /functions/{name}` query: the pairs that are arguments, and the others as a query
/// string for [`parse_query`]. A pair is a result filter when its key is a reserved one or
/// `not.…`, or when its value reads `operator.value`; every other pair is an argument.
pub fn split_function_query(raw: &str) -> Result<(Vec<(String, String)>, String), Refusal> {
    let mut arguments = Vec::new();
    let mut filters = Vec::new();
    for segment in raw.split('&').filter(|segment| !segment.is_empty()) {
        let Some((key_raw, value_raw)) = segment.split_once('=') else {
            filters.push(segment);
            continue;
        };
        let (key, value) = (decode_component(key_raw), decode_component(value_raw));
        // A known operator before the first `.` makes the value a result filter (D-SF9).
        let operator = value
            .split_once('.')
            .is_some_and(|(head, _)| !matches!(Operator::parse(head), Operator::Other(_)));
        let reserved = matches!(
            key.as_str(),
            "select" | "order" | "limit" | "offset" | "and" | "or" | "on_conflict" | "columns"
        ) || key.starts_with("not.");
        if reserved || operator {
            filters.push(segment);
        } else if let Some(at) = value.find('\0') {
            return Err(plain(malformed(at)));
        } else {
            arguments.push((key, value));
        }
    }
    Ok((arguments, filters.join("&")))
}

fn decode_component(raw: &str) -> String {
    if raw.is_empty() {
        return String::new();
    }
    form_urlencoded::parse(raw.as_bytes())
        .next()
        .map(|(key, _)| key.into_owned())
        .unwrap_or_default()
}

fn parse_filter(column: String, value: &str) -> Result<Expr, TableError> {
    let mut cur = Cur::new(value);
    let (negated, op) = read_operation(&mut cur, true)?;
    Ok(Expr::Leaf {
        column,
        negated,
        op,
    })
}

fn parse_logic(
    value: &str,
    negated: bool,
    logic: Logic,
    max_depth: u8,
) -> Result<Expr, TableError> {
    let mut cur = Cur::new(value);
    let terms = read_group(&mut cur, 1, max_depth)?;
    cur.skip_ws();
    if !cur.eof() {
        return Err(malformed(cur.i));
    }
    Ok(Expr::Group {
        negated,
        logic,
        terms,
    })
}

fn parse_select(value: &str) -> Result<Vec<SelectItem>, TableError> {
    if value.is_empty() {
        return Err(malformed(0));
    }
    let mut cur = Cur::new(value);
    let mut items = Vec::new();
    loop {
        cur.skip_ws();
        if cur.eof() {
            return Err(malformed(cur.i));
        }
        items.push(read_select_item(&mut cur)?);
        cur.skip_ws();
        if cur.eat(",") {
            continue;
        }
        break;
    }
    cur.skip_ws();
    if !cur.eof() {
        return Err(malformed(cur.i));
    }
    Ok(items)
}

fn read_select_item(cur: &mut Cur<'_>) -> Result<SelectItem, TableError> {
    let start = cur.i;
    let rest = cur.rest();
    let end = rest.find(',').unwrap_or(rest.len());
    let item = rest[..end].trim_matches(is_ws);
    cur.i += end;
    if item.is_empty() {
        return Err(malformed(start));
    }
    if item.starts_with("...")
        || item.contains("->")
        || item.contains("::")
        || item.contains('(')
        || item.contains(')')
        || item.contains('!')
        || item.contains('.')
    {
        return Err(excluded());
    }
    if item == "*" {
        return Ok(SelectItem::Star);
    }
    if let Some((alias, column)) = item.split_once(':') {
        if alias.is_empty() || column.is_empty() {
            return Err(malformed(start));
        }
        let alias = parse_field_token(alias)?;
        if alias.len() > 63 {
            return Err(limited("max_alias_bytes", 63));
        }
        return Ok(SelectItem::Column {
            alias: Some(alias),
            column: parse_field_token(column)?,
        });
    }
    Ok(SelectItem::Column {
        alias: None,
        column: parse_field_token(item)?,
    })
}

fn parse_order(value: &str) -> Result<Vec<OrderItem>, TableError> {
    if value.is_empty() {
        return Err(malformed(0));
    }
    let mut cur = Cur::new(value);
    let mut items = Vec::new();
    loop {
        if cur.eof() {
            return Err(malformed(cur.i));
        }
        items.push(read_order_item(&mut cur)?);
        if cur.eat(",") {
            continue;
        }
        break;
    }
    if !cur.eof() {
        return Err(malformed(cur.i));
    }
    Ok(items)
}

fn read_order_item(cur: &mut Cur<'_>) -> Result<OrderItem, TableError> {
    let start = cur.i;
    let rest = cur.rest();
    let end = rest.find(',').unwrap_or(rest.len());
    let item = rest[..end].trim_matches(is_ws);
    cur.i += end;
    if item.is_empty() || item.contains("->") {
        return Err(if item.contains("->") {
            excluded()
        } else {
            malformed(start)
        });
    }
    let mut parts = item.split('.');
    let column = parse_field_token(parts.next().unwrap_or(""))?;
    let mut descending = false;
    let mut nulls = None;
    for part in parts {
        match part {
            "asc" => descending = false,
            "desc" => descending = true,
            "nullsfirst" => nulls = Some(Nulls::First),
            "nullslast" => nulls = Some(Nulls::Last),
            _ => return Err(excluded()),
        }
    }
    Ok(OrderItem {
        column,
        descending,
        nulls,
    })
}

fn parse_fields(value: &str) -> Result<Vec<String>, TableError> {
    let mut cur = Cur::new(value);
    let mut names = Vec::new();
    loop {
        cur.skip_ws();
        let start = cur.i;
        let rest = cur.rest();
        let end = rest.find(',').unwrap_or(rest.len());
        let token = rest[..end].trim_matches(is_ws);
        cur.i += end;
        if token.is_empty() {
            return Err(malformed(start));
        }
        names.push(parse_field_token(token)?);
        cur.skip_ws();
        if cur.eat(",") {
            continue;
        }
        break;
    }
    if names.is_empty() || !cur.eof() {
        return Err(malformed(cur.i));
    }
    Ok(names)
}

fn parse_bound(value: &str, limit: &str) -> Result<u64, TableError> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(malformed(0));
    }
    let parsed: u128 = value.parse().map_err(|_| malformed(0))?;
    if parsed > i64::MAX as u128 {
        return Err(limited(limit, i64::MAX as u64));
    }
    Ok(parsed as u64)
}

fn parse_field_token(raw: &str) -> Result<String, TableError> {
    let trimmed = raw.trim_matches(is_ws);
    if trimmed.is_empty() {
        return Err(malformed(0));
    }
    if trimmed.contains("->") {
        return Err(excluded());
    }
    if trimmed.starts_with('"') {
        let mut cur = Cur::new(trimmed);
        let name = read_quoted(&mut cur)?;
        cur.skip_ws();
        if !cur.eof() || name.is_empty() {
            return Err(malformed(cur.i));
        }
        return Ok(name);
    }
    if !trimmed.chars().all(is_bare) {
        return Err(malformed(0));
    }
    Ok(trimmed.to_owned())
}

fn read_group(cur: &mut Cur<'_>, depth: u8, max_depth: u8) -> Result<Vec<Expr>, TableError> {
    if depth > max_depth {
        return Err(limited("depth", u64::from(max_depth)));
    }
    cur.skip_ws();
    if !cur.eat("(") {
        return Err(malformed(cur.i));
    }
    let mut terms = Vec::new();
    loop {
        cur.skip_ws();
        terms.push(read_term(cur, depth, max_depth)?);
        cur.skip_ws();
        if cur.eat(",") {
            continue;
        }
        break;
    }
    if terms.is_empty() || !cur.eat(")") {
        return Err(malformed(cur.i));
    }
    Ok(terms)
}

fn read_term(cur: &mut Cur<'_>, depth: u8, max_depth: u8) -> Result<Expr, TableError> {
    cur.skip_ws();
    let saved = *cur;
    if let Ok(expr) = try_filter_term(cur) {
        return Ok(expr);
    }
    *cur = saved;
    let negated = cur.eat("not.");
    if negated && cur.rest().starts_with("not.") {
        return Err(malformed(cur.i));
    }
    let logic = if cur.eat("and") {
        Logic::And
    } else if cur.eat("or") {
        Logic::Or
    } else {
        return Err(malformed(cur.i));
    };
    let terms = read_group(cur, depth + 1, max_depth)?;
    Ok(Expr::Group {
        negated,
        logic,
        terms,
    })
}

fn try_filter_term(cur: &mut Cur<'_>) -> Result<Expr, TableError> {
    let column = read_field(cur)?;
    if !cur.eat(".") {
        return Err(malformed(cur.i));
    }
    let (negated, op) = read_operation(cur, false)?;
    Ok(Expr::Leaf {
        column,
        negated,
        op,
    })
}

fn read_field(cur: &mut Cur<'_>) -> Result<String, TableError> {
    cur.skip_ws();
    let start = cur.i;
    if cur.rest().starts_with('"') {
        let name = read_quoted(cur)?;
        cur.skip_ws();
        if name.is_empty() {
            return Err(malformed(start));
        }
        return Ok(name);
    }
    if cur.rest().starts_with("->") {
        return Err(excluded());
    }
    let mut name = String::new();
    while let Some(ch) = cur.rest().chars().next() {
        if ch == '-' && cur.rest().starts_with("->") {
            return Err(excluded());
        }
        if !is_bare(ch) {
            break;
        }
        name.push(ch);
        cur.bump();
    }
    let name = name.trim_end_matches(is_ws).to_owned();
    if name.is_empty() {
        return Err(malformed(start));
    }
    Ok(name)
}

fn read_quoted(cur: &mut Cur<'_>) -> Result<String, TableError> {
    let start = cur.i;
    if !cur.eat("\"") {
        return Err(malformed(start));
    }
    let mut out = String::new();
    loop {
        match cur.bump() {
            None => return Err(malformed(start)),
            Some('\\') => {
                let Some(escaped) = cur.bump() else {
                    return Err(malformed(start));
                };
                out.push(escaped);
            }
            Some('"') => return Ok(out),
            Some(ch) => out.push(ch),
        }
    }
}

fn read_operation(cur: &mut Cur<'_>, raw_value: bool) -> Result<(bool, Op), TableError> {
    let negated = cur.eat("not.");
    if negated && cur.rest().starts_with("not.") {
        return Err(malformed(cur.i));
    }
    let name = read_op_token(cur)?;
    if cur.eat("(") {
        let arg_at = cur.i;
        while let Some(ch) = cur.rest().chars().next() {
            if ch == ')' {
                break;
            }
            if !is_arg(ch) {
                return Err(malformed(cur.i));
            }
            cur.bump();
        }
        if cur.i == arg_at || !cur.eat(")") || !cur.eat(".") {
            return Err(malformed(arg_at));
        }
        return Err(excluded());
    }
    if !cur.eat(".") {
        return Err(malformed(cur.i));
    }
    if name == "in" {
        let items = read_list(cur, raw_value)?;
        return Ok((negated, Op::In(items)));
    }
    let value = if raw_value {
        let value = cur.rest().to_owned();
        cur.i = cur.s.len();
        value
    } else {
        read_term_value(cur)
    };
    Ok((negated, op_from(&name, &value)?))
}

fn read_op_token(cur: &mut Cur<'_>) -> Result<String, TableError> {
    let start = cur.i;
    let mut name = String::new();
    while let Some(ch) = cur.rest().chars().next() {
        if !ch.is_ascii_lowercase() {
            break;
        }
        name.push(ch);
        cur.bump();
    }
    if name.is_empty() {
        return Err(malformed(start));
    }
    Ok(name)
}

fn read_list(cur: &mut Cur<'_>, raw_value: bool) -> Result<Vec<String>, TableError> {
    cur.skip_ws();
    if !cur.eat("(") {
        return Err(malformed(cur.i));
    }
    cur.skip_ws();
    let mut items = Vec::new();
    loop {
        if let Some(text) = try_closed_quoted(cur) {
            items.push(text);
        } else {
            items.push(read_bare(cur));
        }
        if cur.eat(",") {
            continue;
        }
        break;
    }
    cur.skip_ws();
    if items.is_empty() || !cur.eat(")") {
        return Err(malformed(cur.i));
    }
    cur.skip_ws();
    if raw_value && !cur.eof() {
        return Err(malformed(cur.i));
    }
    Ok(items)
}

fn try_closed_quoted(cur: &mut Cur<'_>) -> Option<String> {
    if !cur.rest().starts_with('"') {
        return None;
    }
    let saved = *cur;
    let Ok(text) = read_quoted(cur) else {
        *cur = saved;
        return None;
    };
    let next = cur.rest().chars().next();
    if next.is_none() || next == Some(',') || next == Some(')') {
        Some(text)
    } else {
        *cur = saved;
        None
    }
}

fn read_term_value(cur: &mut Cur<'_>) -> String {
    cur.skip_ws();
    if let Some(text) = try_closed_quoted(cur) {
        return text;
    }
    if cur.rest().starts_with('{')
        && let Some(end) = cur.rest().find('}')
        && !cur.rest()[1..end].contains('{')
    {
        let text = cur.rest()[..=end].to_owned();
        cur.i += end + 1;
        return text;
    }
    read_bare(cur)
}

fn read_bare(cur: &mut Cur<'_>) -> String {
    let rest = cur.rest();
    let end = rest.find([',', ')']).unwrap_or(rest.len());
    let text = rest[..end].to_owned();
    cur.i += end;
    text
}

fn op_from(name: &str, value: &str) -> Result<Op, TableError> {
    if EXCLUDED.contains(&name) {
        return Err(excluded());
    }
    match Operator::parse(name) {
        Operator::Eq => Ok(Op::Cmp(CmpKind::Eq, value.to_owned())),
        Operator::Neq => Ok(Op::Cmp(CmpKind::Neq, value.to_owned())),
        Operator::Gt => Ok(Op::Cmp(CmpKind::Gt, value.to_owned())),
        Operator::Gte => Ok(Op::Cmp(CmpKind::Gte, value.to_owned())),
        Operator::Lt => Ok(Op::Cmp(CmpKind::Lt, value.to_owned())),
        Operator::Lte => Ok(Op::Cmp(CmpKind::Lte, value.to_owned())),
        Operator::Like => Ok(Op::Like {
            case_insensitive: false,
            pattern: stars(value),
        }),
        Operator::Ilike => Ok(Op::Like {
            case_insensitive: true,
            pattern: stars(value),
        }),
        Operator::Is => is_value(value),
        Operator::In | Operator::Not | Operator::Other(_) => Err(unknown_op()),
    }
}

fn is_value(value: &str) -> Result<Op, TableError> {
    match value.trim_matches(is_ws).to_ascii_lowercase().as_str() {
        "null" => Ok(Op::Is(IsValue::Null)),
        "true" => Ok(Op::Is(IsValue::True)),
        "false" => Ok(Op::Is(IsValue::False)),
        "unknown" => Err(excluded()),
        _ => Err(unknown_op()),
    }
}

fn stars(value: &str) -> String {
    value.replace('*', "%")
}

fn is_bare(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || matches!(ch, '_' | '$' | ' ' | '-')
}

fn is_arg(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || matches!(ch, '_' | '$' | ' ')
}

fn is_ws(ch: char) -> bool {
    ch == ' ' || ch == '\t'
}

const EXCLUDED: &[&str] = &[
    "match",
    "imatch",
    "isdistinct",
    "fts",
    "plfts",
    "phfts",
    "wfts",
    "cs",
    "cd",
    "ov",
    "sl",
    "sr",
    "nxr",
    "nxl",
    "adj",
];

fn malformed(position: usize) -> TableError {
    TableError::InvalidQuery {
        fault: QueryFault::Malformed { position },
    }
}

fn unknown_op() -> TableError {
    TableError::InvalidQuery {
        fault: QueryFault::UnknownOperator,
    }
}

fn limited(limit: &str, n: u64) -> TableError {
    TableError::InvalidQuery {
        fault: QueryFault::LimitExceeded {
            limit: limit.to_owned(),
            n,
        },
    }
}

#[derive(Clone, Copy)]
struct Cur<'a> {
    s: &'a str,
    i: usize,
}

impl<'a> Cur<'a> {
    fn new(s: &'a str) -> Self {
        Self { s, i: 0 }
    }

    fn rest(self) -> &'a str {
        &self.s[self.i..]
    }

    fn eof(self) -> bool {
        self.i >= self.s.len()
    }

    fn skip_ws(&mut self) {
        while self.rest().starts_with([' ', '\t']) {
            self.i += 1;
        }
    }

    fn eat(&mut self, lit: &str) -> bool {
        if self.rest().starts_with(lit) {
            self.i += lit.len();
            true
        } else {
            false
        }
    }

    fn bump(&mut self) -> Option<char> {
        let ch = self.rest().chars().next()?;
        self.i += ch.len_utf8();
        Some(ch)
    }
}

#[cfg(test)]
fn print_query(query: &Query) -> String {
    let mut pairs = Vec::new();
    for expr in &query.filter {
        let (key, value) = print_expr(expr);
        pairs.push(encode_pair(&key, &value));
    }
    if let Some(select) = &query.select {
        let text = select
            .iter()
            .map(|item| match item {
                SelectItem::Star => "*".to_owned(),
                SelectItem::Column {
                    alias: Some(alias),
                    column,
                } => format!("{alias}:{column}"),
                SelectItem::Column {
                    alias: None,
                    column,
                } => column.clone(),
            })
            .collect::<Vec<_>>()
            .join(",");
        pairs.push(encode_pair("select", &text));
    }
    if !query.order.is_empty() {
        let text = query
            .order
            .iter()
            .map(|item| {
                let mut text = item.column.clone();
                if item.descending {
                    text.push_str(".desc");
                }
                match item.nulls {
                    Some(Nulls::First) => text.push_str(".nullsfirst"),
                    Some(Nulls::Last) => text.push_str(".nullslast"),
                    None => {}
                }
                text
            })
            .collect::<Vec<_>>()
            .join(",");
        pairs.push(encode_pair("order", &text));
    }
    if let Some(limit) = query.page.limit {
        pairs.push(encode_pair("limit", &limit.to_string()));
    }
    if query.page.offset != 0 {
        pairs.push(encode_pair("offset", &query.page.offset.to_string()));
    }
    if let Some(names) = &query.on_conflict {
        pairs.push(encode_pair("on_conflict", &names.join(",")));
    }
    pairs.join("&")
}

#[cfg(test)]
fn encode_pair(key: &str, value: &str) -> String {
    let mut out = String::new();
    out.extend(form_urlencoded::byte_serialize(key.as_bytes()));
    out.push('=');
    out.extend(form_urlencoded::byte_serialize(value.as_bytes()));
    out
}

#[cfg(test)]
fn print_expr(expr: &Expr) -> (String, String) {
    match expr {
        Expr::Leaf {
            column,
            negated,
            op,
        } => {
            let mut value = String::new();
            if *negated {
                value.push_str("not.");
            }
            value.push_str(&print_op(op));
            (column.clone(), value)
        }
        Expr::Group {
            negated,
            logic,
            terms,
        } => {
            let key = match (negated, logic) {
                (false, Logic::And) => "and",
                (false, Logic::Or) => "or",
                (true, Logic::And) => "not.and",
                (true, Logic::Or) => "not.or",
            };
            let body = terms.iter().map(print_term).collect::<Vec<_>>().join(",");
            (key.to_owned(), format!("({body})"))
        }
    }
}

#[cfg(test)]
fn print_term(expr: &Expr) -> String {
    match expr {
        Expr::Leaf {
            column,
            negated,
            op,
        } => {
            let mark = if *negated { "not." } else { "" };
            format!("{column}.{mark}{}", print_op(op))
        }
        Expr::Group {
            negated,
            logic,
            terms,
        } => {
            let mark = if *negated { "not." } else { "" };
            let word = if *logic == Logic::And { "and" } else { "or" };
            let body = terms.iter().map(print_term).collect::<Vec<_>>().join(",");
            format!("{mark}{word}({body})")
        }
    }
}

#[cfg(test)]
fn print_op(op: &Op) -> String {
    match op {
        Op::Cmp(kind, value) => format!("{}.{}", cmp_name(*kind), value),
        Op::In(items) => format!("in.({})", items.join(",")),
        Op::Like {
            case_insensitive,
            pattern,
        } => {
            let name = if *case_insensitive { "ilike" } else { "like" };
            format!("{name}.{}", pattern.replace('%', "*"))
        }
        Op::Is(IsValue::Null) => "is.null".to_owned(),
        Op::Is(IsValue::True) => "is.true".to_owned(),
        Op::Is(IsValue::False) => "is.false".to_owned(),
    }
}

#[cfg(test)]
fn cmp_name(kind: CmpKind) -> &'static str {
    match kind {
        CmpKind::Eq => "eq",
        CmpKind::Neq => "neq",
        CmpKind::Gt => "gt",
        CmpKind::Gte => "gte",
        CmpKind::Lt => "lt",
        CmpKind::Lte => "lte",
    }
}

#[cfg(test)]
mod tests {
    fn split(raw: &str) -> (Vec<(String, String)>, String) {
        split_function_query(raw).unwrap_or_else(|_| panic!("{raw}"))
    }

    #[test]
    fn a_pair_is_a_result_filter_by_its_key_or_by_the_form_of_its_value() {
        let (args, rest) = split(
            "customer=acme&since=2026-01-01T00%3A00%3A00Z&name=eq.acme&order=id.desc&limit=2\
             &or=(a.eq.1,b.eq.2)&not.and=(a.eq.1)&id=in.(1,2)&nick=not.eq.x",
        );
        assert_eq!(
            args,
            [
                ("customer".to_owned(), "acme".to_owned()),
                ("since".to_owned(), "2026-01-01T00:00:00Z".to_owned()),
            ]
        );
        assert_eq!(
            rest,
            "name=eq.acme&order=id.desc&limit=2&or=(a.eq.1,b.eq.2)&not.and=(a.eq.1)&id=in.(1,2)&nick=not.eq.x"
        );
    }

    #[test]
    fn a_value_that_only_looks_like_a_dotted_name_is_an_argument() {
        let (args, rest) = split("code=a.b&version=1.2.3&word=eq&path=eqx.y");
        assert_eq!(args.len(), 4, "{args:?}");
        assert_eq!(rest, "");
    }

    #[test]
    fn a_reserved_key_stays_a_filter_even_when_its_value_is_plain() {
        let (args, rest) = split("select=id&offset=2&on_conflict=id&columns=a");
        assert!(args.is_empty());
        assert_eq!(rest, "select=id&offset=2&on_conflict=id&columns=a");
    }

    #[test]
    fn an_argument_with_a_nul_is_malformed_and_a_bare_segment_is_left_to_the_parser() {
        assert!(split_function_query("a=x%00y").is_err());
        let (args, rest) = split("flag&a=1");
        assert_eq!((args.len(), rest.as_str()), (1, "flag"));
    }

    use stair_table::Page;

    use super::*;
    use stair_table::Unsupported;

    fn parse(raw: &str) -> Result<Query, TableError> {
        parse_inner(raw, Method::Get, &QueryLimits::default())
    }

    fn fault(err: TableError) -> &'static str {
        match err {
            TableError::InvalidQuery {
                fault: QueryFault::Malformed { .. },
            } => "malformed",
            TableError::InvalidQuery {
                fault: QueryFault::UnknownOperator,
            } => "unknown",
            TableError::InvalidQuery {
                fault: QueryFault::LimitExceeded { .. },
            } => "limit",
            TableError::NotSupported {
                what: Unsupported::Excluded,
            } => "excluded",
            TableError::NotSupported {
                what: Unsupported::Deferred(_),
            } => "deferred",
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn grammar_rows_and_named_strings() {
        let rows = [
            ("id=eq.1", "ok"),
            ("id=neq.1", "ok"),
            ("qty=gt.2&qty=lte.5", "ok"),
            ("price=gte.1.5&price=lt.3", "ok"),
            ("id=in.(1,3,5)", "ok"),
            ("id=in.()", "ok"),
            ("qty=is.null", "ok"),
            ("active=is.true", "ok"),
            ("active=is.false", "ok"),
            ("qty=is.NULL", "ok"),
            ("name=like.*pp*", "ok"),
            ("name=ilike.a*", "ok"),
            ("qty=not.is.null", "ok"),
            ("id=not.in.(1,2)", "ok"),
            ("or=(qty.lt.2,qty.gt.5)", "ok"),
            (
                "and=(id.gt.1,or(name.eq.x,not.and(qty.is.null,active.is.true)))",
                "ok",
            ),
            ("not.or=(id.eq.1,id.eq.2)", "ok"),
            (r#"name=in.("a,b","c\"d")"#, "ok"),
            (r#"or=(name.eq."x.y",name.eq."a,b")"#, "ok"),
            ("or=(name.eq.x.y,name.eq.a:b)", "ok"),
            (r#"name=in.("a"b,c)"#, "ok"),
            ("name=eq.a%2Cb", "ok"),
            ("name=eq.x+y", "ok"),
            (r#"name=eq."x""#, "ok"),
            ("or=(id.eq.1)x", "malformed"),
            ("foo", "malformed"),
            ("select=id&select=name", "malformed"),
            ("order=id&order=name", "malformed"),
            ("limit=1&limit=2", "malformed"),
            ("offset=1&offset=2", "malformed"),
            ("id=foo.1", "unknown"),
            ("id=gtt.1", "unknown"),
            ("qty=is.not_null", "unknown"),
            ("qty=is.maybe", "unknown"),
            ("selct=id", "malformed"),
            ("select=id:", "malformed"),
            ("select=", "malformed"),
            ("name=match.^a", "excluded"),
            ("qty=is.unknown", "excluded"),
            ("columns=id", "excluded"),
            ("a->b=eq.1", "excluded"),
            ("rel.col=eq.1", "excluded"),
            ("id=eq(any).1", "excluded"),
            ("select=id::text", "excluded"),
            ("select=id->name", "excluded"),
            ("order=payload->id", "excluded"),
            ("order=rel.col", "excluded"),
            ("or=(a.eq.1,or(b.eq.1,or(c.eq.1)))", "ok"),
            ("or=(a.eq.1,or(b.eq.1,or(c.eq.1,or(d.eq.1))))", "limit"),
        ];
        for (raw, expect) in rows {
            let got = match parse(raw) {
                Ok(_) => "ok",
                Err(err) => fault(err),
            };
            assert_eq!(got, expect, "{raw}");
        }
    }

    #[test]
    fn f11_encoded_nul_in_a_filter_is_a_400() {
        let err = parse("title=eq.a%00b").unwrap_err();
        assert!(matches!(err, TableError::InvalidQuery { .. }));
    }

    #[test]
    fn decoded_values_quotes_and_bounds() {
        let query = parse("name=eq.a%2Cb&name=eq.x+y").unwrap();
        match &query.filter[0] {
            Expr::Leaf {
                op: Op::Cmp(_, value),
                ..
            } => assert_eq!(value, "a,b"),
            other => panic!("{other:?}"),
        }
        match &query.filter[1] {
            Expr::Leaf {
                op: Op::Cmp(_, value),
                ..
            } => assert_eq!(value, "x y"),
            other => panic!("{other:?}"),
        }
        let quoted = parse(r#"name=eq."x""#).unwrap();
        match &quoted.filter[0] {
            Expr::Leaf {
                op: Op::Cmp(_, value),
                ..
            } => assert_eq!(value, r#""x""#),
            other => panic!("{other:?}"),
        }
        let like = parse("name=like.*pp*").unwrap();
        match &like.filter[0] {
            Expr::Leaf {
                op: Op::Like { pattern, .. },
                ..
            } => assert_eq!(pattern, "%pp%"),
            other => panic!("{other:?}"),
        }
        let list = parse(r#"name=in.("a,b","c\"d")"#).unwrap();
        match &list.filter[0] {
            Expr::Leaf {
                op: Op::In(items), ..
            } => assert_eq!(items, &[r"a,b", r#"c"d"#]),
            other => panic!("{other:?}"),
        }
        let bare = parse(r#"name=in.("a"b,c)"#).unwrap();
        match &bare.filter[0] {
            Expr::Leaf {
                op: Op::In(items), ..
            } => assert_eq!(items, &[r#""a"b"#, "c"]),
            other => panic!("{other:?}"),
        }
        let alias = "a".repeat(63);
        assert!(parse(&format!("select={alias}:id")).is_ok());
        let long = "a".repeat(64);
        assert_eq!(
            fault(parse(&format!("select={long}:id")).unwrap_err()),
            "limit"
        );
        assert!(parse(&format!("limit={}", i64::MAX)).is_ok());
        assert!(parse(&format!("offset={}", i64::MAX)).is_ok());
        assert_eq!(
            fault(parse(&format!("limit={}", i64::MAX as u64 + 1)).unwrap_err()),
            "limit"
        );
        assert_eq!(fault(parse("limit=-1").unwrap_err()), "malformed");
        assert_eq!(fault(parse("limit=abc").unwrap_err()), "malformed");
        let page = parse("order=qty.desc.nullslast,id&limit=0&offset=1").unwrap();
        assert!(page.order[0].descending);
        assert_eq!(page.order[0].nulls, Some(Nulls::Last));
        assert_eq!(page.order[1].column, "id");
        assert_eq!(
            page.page,
            Page {
                offset: 1,
                limit: Some(0)
            }
        );
    }

    #[test]
    fn limit_on_patch_is_excluded_and_conflict_is_post_only() {
        let err = parse_inner("limit=1", Method::Patch, &QueryLimits::default()).unwrap_err();
        assert_eq!(fault(err), "excluded");
        let err = parse_inner("on_conflict=id", Method::Get, &QueryLimits::default()).unwrap_err();
        assert_eq!(fault(err), "excluded");
        assert!(parse_inner("on_conflict=id,name", Method::Post, &QueryLimits::default()).is_ok());
    }

    #[test]
    fn printer_round_trip() {
        let raw = "id=eq.1&or=(name.eq.ab,name.eq.cd)&select=id,label:name&order=id.desc&limit=2&offset=3";
        let query = parse(raw).unwrap();
        let again = parse(&print_query(&query)).unwrap();
        assert_eq!(query, again);
    }
}

#[cfg(test)]
mod prop {
    use proptest::prelude::*;
    use stair_table::Page;

    use super::*;

    proptest! {
        #[test]
        fn arbitrary_input_does_not_panic(raw in ".{0,80}") {
            let _ = parse_query(&raw, Method::Get, &QueryLimits::default());
        }

        #[test]
        fn generated_query_round_trips(body in "[a-z]{1,6}", value in "[a-z0-9]{0,8}") {
            let column = format!("c{body}");
            let query = Query {
                filter: vec![Expr::Leaf {
                    column,
                    negated: false,
                    op: Op::Cmp(CmpKind::Eq, value),
                }],
                select: Some(vec![SelectItem::Star]),
                order: vec![OrderItem { column: "id".into(), descending: false, nulls: None }],
                page: Page { offset: 0, limit: Some(1) },
                on_conflict: None,
            };
            let printed = print_query(&query);
            let parsed = parse_inner(&printed, Method::Get, &QueryLimits::default()).unwrap();
            assert_eq!(parsed.filter, query.filter);
            assert_eq!(parsed.select, query.select);
            assert_eq!(parsed.order, query.order);
            assert_eq!(parsed.page, query.page);
        }
    }
}
