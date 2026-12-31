// SPDX-License-Identifier: Apache-2.0
//! The naming and label rules (architecture D2 to D5) as a check every crate's metrics test runs
//! on the scrape page it produced. It reads only what is on the page: a labelled family shows
//! once a series of it exists, so each test touches its families before it checks.

use std::collections::BTreeMap;

/// Label names that would carry a tenant, a caller or free text. None may be a label (D5).
const FORBIDDEN_LABELS: &[&str] = &[
    "org",
    "org_id",
    "tenant",
    "table",
    "table_name",
    "namespace",
    "principal",
    "user",
    "user_id",
    "email",
    "token",
    "sql",
    "query",
    "statement",
    "address",
    "addr",
    "ip",
    "host",
    "path",
    "url",
    "stream",
    "slot",
    "key",
    "bucket",
    "pipeline",
    "worker_id",
];

/// The most series one family may show in a test (a guard against a label that grows).
const MAX_SERIES: usize = 200;

/// Every rule the page breaks, one line each; empty when it is clean.
pub fn violations(page: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut series: BTreeMap<String, usize> = BTreeMap::new();
    for line in page.lines() {
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            let mut parts = rest.split_whitespace();
            let (Some(name), Some(kind)) = (parts.next(), parts.next()) else {
                found.push(format!("unreadable TYPE line: {line}"));
                continue;
            };
            check_name(name, kind, &mut found);
            continue;
        }
        if line.starts_with('#') || line.is_empty() {
            continue;
        }
        let name_end = line.find(['{', ' ']).unwrap_or(line.len());
        let family = family_of(&line[..name_end]);
        *series.entry(family.to_owned()).or_default() += 1;
        if let (Some(open), Some(close)) = (line.find('{'), line.rfind('}')) {
            for pair in split_labels(&line[open + 1..close]) {
                let label = pair.split('=').next().unwrap_or_default();
                if FORBIDDEN_LABELS.contains(&label) {
                    found.push(format!(
                        "{family}: label `{label}` may carry a tenant or free text"
                    ));
                }
            }
        }
    }
    for (family, count) in series {
        if count > MAX_SERIES {
            found.push(format!("{family}: {count} series, over {MAX_SERIES}"));
        }
    }
    found.sort();
    found.dedup();
    found
}

/// Panics with every violation on `encode()`'s page. With `STAIR_METRICS_DUMP` set to a
/// directory, it also writes the page there as `<test thread name>.prom`, which is how the
/// catalogue in the unit docs is produced.
pub fn assert_clean() {
    let page = crate::encode();
    if let Some(dir) = std::env::var_os("STAIR_METRICS_DUMP") {
        let name = std::thread::current()
            .name()
            .unwrap_or("page")
            .replace("::", "-");
        let path = std::path::Path::new(&dir).join(format!("{name}.prom"));
        if let Err(error) = std::fs::write(&path, &page) {
            tracing::warn!(%error, path = %path.display(), "metrics page not written");
        }
    }
    let found = violations(&page);
    assert!(
        found.is_empty(),
        "metric rules broken:\n{}",
        found.join("\n")
    );
}

fn check_name(name: &str, kind: &str, found: &mut Vec<String>) {
    if !name.starts_with("stair_") {
        found.push(format!("{name}: does not start with stair_"));
    }
    if !name
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        found.push(format!("{name}: not snake_case"));
    }
    let timed = ["duration", "_age", "_lag", "_wait"]
        .iter()
        .any(|word| name.contains(word));
    match kind {
        "counter" if !name.ends_with("_total") => {
            found.push(format!("{name}: a counter must end in _total"));
        }
        "histogram" | "gauge" if timed && !name.ends_with("_seconds") => {
            found.push(format!("{name}: a time must be in seconds"));
        }
        _ => {}
    }
}

/// `stair_x_seconds_bucket` and `_sum`, `_count` belong to `stair_x_seconds`.
fn family_of(sample: &str) -> &str {
    ["_bucket", "_sum", "_count", "_created"]
        .iter()
        .find_map(|suffix| sample.strip_suffix(suffix))
        .unwrap_or(sample)
}

/// `a="1",b="x,y"` into its pairs, commas inside quotes kept.
fn split_labels(labels: &str) -> Vec<&str> {
    let (mut pairs, mut start, mut quoted) = (Vec::new(), 0, false);
    for (at, ch) in labels.char_indices() {
        match ch {
            '"' => quoted = !quoted,
            ',' if !quoted => {
                pairs.push(&labels[start..at]);
                start = at + 1;
            }
            _ => {}
        }
    }
    if start < labels.len() {
        pairs.push(&labels[start..]);
    }
    pairs
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lint_accepts_a_clean_page() {
        let page = "# HELP stair_x_requests_total X.\n# TYPE stair_x_requests_total counter\n\
                    stair_x_requests_total{outcome=\"ok\",route=\"/a/{b}\"} 1\n\
                    # TYPE stair_x_duration_seconds histogram\n\
                    stair_x_duration_seconds_bucket{le=\"0.1\"} 1\n";
        assert_eq!(violations(page), Vec::<String>::new());
    }

    #[test]
    fn lint_names_each_broken_rule() {
        let page = "# TYPE stair_x_requests counter\n# TYPE stair_x_duration histogram\n\
                    # TYPE other_y gauge\n\
                    stair_z_total{org=\"acme\",outcome=\"a,b\"} 1\n";
        let found = violations(page);
        assert_eq!(found.len(), 4, "{found:?}");
        assert!(found.iter().any(|line| line.contains("label `org`")));
    }
}
