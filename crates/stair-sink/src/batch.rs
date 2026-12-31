// SPDX-License-Identifier: Apache-2.0
//! [`table_ops`]: a [`WritePlan`] as the writer's [`TableOps`].

use stair_bridge::{ApplyMode, TableOps, batch_upserts};

use crate::keys::UpsertKey;
use crate::plan::WritePlan;

/// [`TableOps`] for every table in `plan`: no key is `Insert`, a key is `Upsert`.
#[must_use]
pub fn table_ops(plan: &WritePlan) -> Vec<TableOps> {
    plan.writes
        .iter()
        .map(|tw| TableOps {
            table: tw.table.clone(),
            columns: tw.schema.columns.clone(),
            key: tw.schema.key.as_columns().to_vec(),
            mode: match tw.schema.key {
                UpsertKey::None => ApplyMode::Insert,
                UpsertKey::Columns(_) => ApplyMode::Upsert,
            },
            ops: batch_upserts(tw.rows.iter().cloned()),
        })
        .collect()
}
