// SPDX-License-Identifier: Apache-2.0
//! MCP tool calls (P13.9 ticket 9): each call by tool and outcome, its latency, and each call
//! refused before it ran. The tool label is a catalog row's own name, a closed set; a name a
//! client sent that matches no visible row is never a label.

use std::sync::LazyLock;

use stair_metrics::{
    Counter, EncodeLabelSet, Family, Histogram, Timer, Unit, label_values, slow_latency,
};

label_values! {
    /// How a tool call that ran ended.
    pub enum ToolEnd {
        Ok => "ok",
        Error => "error",
    }
}

label_values! {
    /// Why a call was refused before it ran.
    pub enum Refused {
        /// No visible tool has that name.
        Hidden => "hidden",
        /// The client sent `org` to a server whose org is fixed.
        PinnedOrg => "pinned_org",
        /// The hosted server's caller named an org outside its organization.
        OutsideOrg => "outside_org",
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ToolLabels {
    tool: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct EndLabels {
    tool: &'static str,
    outcome: ToolEnd,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RefusedLabels {
    reason: Refused,
}

type Histograms<L> = Family<L, Histogram, fn() -> Histogram>;

struct McpMetrics {
    calls: Family<EndLabels, Counter>,
    duration: Histograms<ToolLabels>,
    refused: Family<RefusedLabels, Counter>,
}

static MCP: LazyLock<McpMetrics> = LazyLock::new(|| {
    let metrics = McpMetrics {
        calls: Family::default(),
        duration: Family::new_with_constructor(slow_latency),
        refused: Family::default(),
    };
    let mut registry = stair_metrics::registry();
    registry.register(
        "mcp_tool_calls",
        "MCP tool calls that ran, by tool and outcome",
        metrics.calls.clone(),
    );
    registry.register_with_unit(
        "mcp_tool_call_duration",
        "MCP tool call latency by tool, the Table API round trips included",
        Unit::Seconds,
        metrics.duration.clone(),
    );
    registry.register(
        "mcp_tool_refusals",
        "MCP tool calls refused before they ran, by reason",
        metrics.refused.clone(),
    );
    drop(registry);
    metrics
});

/// Registers the families, so they show on the first scrape.
pub fn init() {
    LazyLock::force(&MCP);
}

/// Records one tool call that ran.
pub fn called(tool: &'static str, timer: Timer, is_error: bool) {
    timer.observe(&MCP.duration.get_or_create(&ToolLabels { tool }));
    let outcome = if is_error {
        ToolEnd::Error
    } else {
        ToolEnd::Ok
    };
    MCP.calls.get_or_create(&EndLabels { tool, outcome }).inc();
}

/// Records one call refused before it ran.
pub fn refused(reason: Refused) {
    MCP.refused.get_or_create(&RefusedLabels { reason }).inc();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mcp_metrics_label_by_catalog_name() {
        called("read_table", Timer::start(), true);
        refused(Refused::Hidden);
        let page = stair_metrics::encode();
        assert!(
            page.contains("stair_mcp_tool_calls_total{tool=\"read_table\",outcome=\"error\"} 1"),
            "{page}"
        );
        assert!(
            page.contains("stair_mcp_tool_refusals_total{reason=\"hidden\"} 1"),
            "{page}"
        );
    }

    #[test]
    fn mcp_metrics_follow_the_naming_rules() {
        init();
        called("describe_table", Timer::start(), false);
        called("describe_table", Timer::start(), true);
        // Not `Hidden`: the registry is shared, and the test above counts that one.
        refused(Refused::PinnedOrg);
        stair_metrics::assert_clean();
    }
}
