// SPDX-License-Identifier: Apache-2.0
//! Org-document lowering, pipeline-id binding, and the `StairOrg` service
//! (P7.11 D5, D6, D9).

pub(crate) mod chain;
mod create;
pub(crate) mod declare;
mod deploy;
pub(crate) mod egress;
pub(crate) mod function;
mod ids;
mod lower;
mod plan;
mod retire;
mod schedule;
mod service;
mod state;
mod submit;
mod synced;
mod tenancy;
mod view;

pub(crate) use ids::{IdError, PROVISIONAL, RUN_WIDTH, bind_run, resolve};
pub use lower::ssl_mode_wire;
pub(crate) use lower::{LowerError, lower, materialize_input, rebase};
pub use service::{LakeWave, StairOrgService};
pub(crate) use service::{Running, org_pg_config};
pub(crate) use submit::{finish_cut_deploys, log_takeover};
pub use tenancy::Tenancy;

#[cfg(test)]
pub(crate) use ids::alloc_spec_ids;
#[cfg(test)]
pub(crate) use lower::sink_config;

#[cfg(test)]
mod declare_fixture_tests;
#[cfg(test)]
mod tests;
