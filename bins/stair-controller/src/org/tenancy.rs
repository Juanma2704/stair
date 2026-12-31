// SPDX-License-Identifier: Apache-2.0
//! How many orgs one installation holds (P13.7 A4-D2): the gate on every plan and apply, the
//! binding that drop, destroy and a failed first apply free, and the boot table and over-limit
//! mode (A4-D6). The `over_limit` flag is set at boot and checked again after each release; the
//! org and control services of one generation share it.

use std::sync::atomic::{AtomicBool, Ordering};

use stair_catalog::{BindOutcome, InstanceBinding, Limits, OrgDocumentError, OrgId};
use stair_control::pb::control::GetInstanceConfigResponse;
use stair_wire::{INSTANCE_BOUND_PREFIX, INSTANCE_OVER_LIMIT_PREFIX};
use tonic::Status;

use super::service::document_status;

/// A single-org service built without a binding serves no org (fail closed).
const NO_BINDING: &str = "this installation has no instance binding";

/// The live orgs a single-org installation may hold (A4-D1).
const SINGLE_ORG_LIMIT: usize = 1;

/// The tenancy of an installation. The binary that composes the controller sets it; no
/// environment variable, cargo feature or config file does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tenancy {
    /// The open edition: one live org, the first one applied.
    SingleOrg,
    /// The enterprise edition: any number of orgs; `CreateOrg` applies these limits.
    MultiOrg(Limits),
}

/// What a call that passes the gate does to a free installation.
#[derive(Clone, Copy)]
pub(super) enum Write {
    /// A plan and the checks before an apply: binds nothing.
    Check,
    /// An apply about to write: binds the org.
    Bind,
}

impl Tenancy {
    /// Refuses an org that the installation may not serve. The caller holds the org lock.
    /// `MultiOrg` neither reads nor writes the binding.
    ///
    /// # Errors
    ///
    /// `FailedPrecondition` naming the bound org, or for a single-org service with no binding;
    /// `catalog_lost` when the binding cannot be read or written.
    pub(super) async fn admit(
        &self,
        binding: Option<&dyn InstanceBinding>,
        org: &OrgId,
        write: Write,
    ) -> Result<(), Status> {
        if matches!(self, Self::MultiOrg(_)) {
            return Ok(());
        }
        let binding = binding.ok_or_else(|| Status::failed_precondition(NO_BINDING))?;
        let other = match write {
            Write::Check => binding
                .bound()
                .await
                .map_err(document_status)?
                .filter(|held| held != org),
            Write::Bind => match binding.bind(org).await.map_err(document_status)? {
                BindOutcome::Other(held) => Some(held),
                BindOutcome::Bound | BindOutcome::Same => None,
            },
        };
        match other {
            Some(held) => Err(Status::failed_precondition(format!(
                "{INSTANCE_BOUND_PREFIX}{held}"
            ))),
            None => Ok(()),
        }
    }

    /// Frees a single-org installation that is bound to `org`, and checks over-limit again. When
    /// exactly one live org is left, binds it, replacing any binding (A4-D6). With no live org
    /// it clears no other binding: that one belongs to a first apply with no document stored yet.
    ///
    /// # Errors
    ///
    /// `catalog_lost` when the binding cannot be written.
    pub(super) async fn release(
        &self,
        binding: Option<&dyn InstanceBinding>,
        org: &OrgId,
        over_limit: &AtomicBool,
    ) -> Result<(), Status> {
        if let (Self::SingleOrg, Some(binding)) = (self, binding) {
            binding.clear_if(org).await.map_err(document_status)?;
            let live = binding.live_orgs().await.map_err(document_status)?;
            if let [only] = live.as_slice()
                && let BindOutcome::Other(stale) =
                    binding.bind(only).await.map_err(document_status)?
            {
                binding.clear_if(&stale).await.map_err(document_status)?;
                binding.bind(only).await.map_err(document_status)?;
            }
            // Last, so writes stay refused until the binding names the org that stays.
            over_limit.store(live.len() > SINGLE_ORG_LIMIT, Ordering::SeqCst);
        }
        Ok(())
    }

    /// The boot table of A4-D6, run before the org server serves: a binding whose org is not
    /// live is cleared, a sole live org is bound, and more than one sets `over_limit` and is
    /// logged, one line each.
    ///
    /// # Errors
    ///
    /// The catalog's error when the binding cannot be read or written.
    pub(crate) async fn settle_at_boot(
        &self,
        binding: &dyn InstanceBinding,
        over_limit: &AtomicBool,
    ) -> Result<(), OrgDocumentError> {
        if matches!(self, Self::MultiOrg(_)) {
            return Ok(());
        }
        let live = binding.live_orgs().await?;
        if let Some(held) = binding.bound().await?
            && !live.contains(&held)
        {
            binding.clear_if(&held).await?;
        }
        if let [only] = live.as_slice()
            && binding.bind(only).await? == BindOutcome::Bound
        {
            tracing::info!(
                org = only.as_str(),
                "bound this installation to its one live org"
            );
        }
        if live.len() > SINGLE_ORG_LIMIT {
            over_limit.store(true, Ordering::SeqCst);
            for org in &live {
                tracing::error!(
                    org = org.as_str(),
                    "more than one live org: drop or destroy all but one, or run \
                     stair-enterprise-server on the same catalog",
                );
            }
        }
        Ok(())
    }

    /// Refuses a write while a single-org installation is over the limit (A4-D6).
    ///
    /// # Errors
    ///
    /// `FailedPrecondition` naming every live org; `catalog_lost` when they cannot be read.
    pub(super) async fn refuse_over_limit(
        &self,
        binding: Option<&dyn InstanceBinding>,
        over_limit: &AtomicBool,
    ) -> Result<(), Status> {
        let (Self::SingleOrg, Some(binding)) = (self, binding) else {
            return Ok(());
        };
        if !over_limit.load(Ordering::SeqCst) {
            return Ok(());
        }
        let live = binding.live_orgs().await.map_err(document_status)?;
        let named: Vec<&str> = live.iter().map(OrgId::as_str).collect();
        Err(Status::failed_precondition(format!(
            "{INSTANCE_OVER_LIMIT_PREFIX}{}",
            named.join(", ")
        )))
    }

    /// Fills the tenancy fields of `GetInstanceConfig`; `MultiOrg` leaves them all unset.
    ///
    /// # Errors
    ///
    /// `catalog_lost` when the binding or the live orgs cannot be read.
    pub(crate) async fn describe(
        &self,
        binding: Option<&dyn InstanceBinding>,
        over_limit: &AtomicBool,
        reply: &mut GetInstanceConfigResponse,
    ) -> Result<(), Status> {
        if matches!(self, Self::MultiOrg(_)) {
            return Ok(());
        }
        reply.single_org = true;
        let Some(binding) = binding else {
            return Ok(());
        };
        let held = binding.bound().await.map_err(document_status)?;
        let live = binding.live_orgs().await.map_err(document_status)?;
        reply.bound_org = held.map_or_else(String::new, |org| org.as_str().to_owned());
        reply.over_limit = over_limit.load(Ordering::SeqCst);
        reply.live_orgs = live.iter().map(|org| org.as_str().to_owned()).collect();
        Ok(())
    }
}
