// SPDX-License-Identifier: Apache-2.0
//! Where a Lake read spends its time (Lake read tickets LR0): one histogram family with a sample
//! per stage, and the manifests each scan planned over. The worker records the stages it owns
//! (authorize, the controller's table lookup, the catalog load); this crate records planning and
//! the data read. No label names an org, a table or a file (architecture D5).

use std::sync::LazyLock;

use stair_metrics::{
    BATCH_ROWS, EncodeLabelSet, Family, Histogram, Timer, Unit, histogram, label_values,
    slow_latency,
};

label_values! {
    /// A stage of one Lake statement.
    pub enum LakeReadStage {
        /// The worker's org check, once per Flight call.
        Authorize => "authorize",
        /// The controller's `GetStairTable`, once per table a plan resolves.
        GetTable => "get_table",
        /// The catalog's `loadTable` and the snapshot pin.
        LoadTable => "load_table",
        /// Reading the manifest list and the manifests of the pinned snapshot.
        PlanFiles => "plan_files",
        /// The physical plan, `plan_files` included.
        PhysicalPlan => "physical_plan",
        /// One scan partition, from its stream's creation to its last batch.
        DataRead => "data_read",
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct StageLabels {
    stage: LakeReadStage,
}

type Histograms<L> = Family<L, Histogram, fn() -> Histogram>;

struct ReadMetrics {
    stage: Histograms<StageLabels>,
    manifests: Histogram,
}

static READ: LazyLock<ReadMetrics> = LazyLock::new(|| {
    let metrics = ReadMetrics {
        stage: Family::new_with_constructor(slow_latency),
        manifests: histogram(BATCH_ROWS),
    };
    let mut registry = stair_metrics::registry();
    registry.register_with_unit(
        "lake_read_stage",
        "Where a Lake read spends its time, by stage; batch runs over Lake tables included",
        Unit::Seconds,
        metrics.stage.clone(),
    );
    registry.register(
        "lake_read_manifests",
        "Manifests in the manifest list of one planned Lake scan",
        metrics.manifests.clone(),
    );
    metrics
});

/// Registers the families, so they show on the first scrape.
pub fn init_read_metrics() {
    LazyLock::force(&READ);
}

/// Records one stage that started at `timer`.
pub fn lake_read_stage(stage: LakeReadStage, timer: Timer) {
    timer.observe(&READ.stage.get_or_create(&StageLabels { stage }));
}

/// Records the manifest count of one planned scan.
#[cfg_attr(not(feature = "iceberg"), allow(dead_code))]
pub(crate) fn lake_read_manifests(count: usize) {
    READ.manifests.observe(count as f64);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_metrics_follow_the_naming_rules() {
        for stage in [
            LakeReadStage::Authorize,
            LakeReadStage::GetTable,
            LakeReadStage::LoadTable,
            LakeReadStage::PlanFiles,
            LakeReadStage::PhysicalPlan,
            LakeReadStage::DataRead,
        ] {
            lake_read_stage(stage, Timer::start());
        }
        lake_read_manifests(3);
        let page = stair_metrics::encode();
        assert!(
            page.contains("stair_lake_read_stage_seconds_count{stage=\"plan_files\"}"),
            "{page}"
        );
        assert!(page.contains("stair_lake_read_manifests_count"), "{page}");
        stair_metrics::assert_clean();
    }
}
