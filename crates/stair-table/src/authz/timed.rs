// SPDX-License-Identifier: Apache-2.0
//! Times and counts every authorization question (P13.9 ticket 4) by wrapping the gate and the
//! authority, so the open and the kernel implementations are measured the same way and neither
//! knows it.

use std::collections::BTreeSet;
use std::sync::Arc;

use async_trait::async_trait;
use stair_bridge::{PgSession, SessionBinding};
use stair_metrics::Timer;

use super::{Gate, NewSourceWriter, OrgAuthority, SourceId, SourceStanding, SourceWriterRow};
use crate::error::{Refusal, TableError};
use crate::gate::Privilege;
use crate::metrics::{Check, Decision, checked};
use crate::model::{OrgId, OrgRole, Principal, ResolvedTable};
use crate::query::Page;

/// Wraps a gate so each answer is timed and counted.
pub fn timed_gate(gate: Arc<dyn Gate>) -> Arc<dyn Gate> {
    Arc::new(TimedGate(gate))
}

/// Wraps an authority so each answer is timed and counted.
pub fn timed_authority(authority: Arc<dyn OrgAuthority>) -> Arc<dyn OrgAuthority> {
    Arc::new(TimedAuthority(authority))
}

fn record<T>(check: Check, timer: Timer, result: Result<T, TableError>) -> Result<T, TableError> {
    checked(check, timer, Decision::of(&result));
    result
}

fn record_refusal<T>(check: Check, timer: Timer, result: Result<T, Refusal>) -> Result<T, Refusal> {
    let decision = match &result {
        Ok(_) => Decision::Granted,
        // A source call's bad id, tables or page is the caller's mistake, not a kernel fault.
        Err(refusal)
            if matches!(
                check,
                Check::MakeSource
                    | Check::RemoveSource
                    | Check::Standing
                    | Check::Sweep
                    | Check::ListSources
            ) && matches!(
                refusal.error,
                TableError::InvalidRecord { .. } | TableError::InvalidQuery { .. }
            ) =>
        {
            Decision::Denied
        }
        Err(refusal) => Decision::of::<()>(&Err(refusal.error.clone())),
    };
    checked(check, timer, decision);
    result
}

struct TimedGate(Arc<dyn Gate>);

#[async_trait]
impl Gate for TimedGate {
    fn binding(&self, caller: &Principal) -> Result<Option<SessionBinding>, TableError> {
        let timer = Timer::start();
        record(Check::Binding, timer, self.0.binding(caller))
    }

    async fn on_connect(&self, db: &mut PgSession) -> Result<(), TableError> {
        let timer = Timer::start();
        record(Check::OnConnect, timer, self.0.on_connect(db).await)
    }

    async fn table(
        &self,
        db: &mut PgSession,
        table: &ResolvedTable,
        caller: &Principal,
        asked: Privilege,
    ) -> Result<(), TableError> {
        let timer = Timer::start();
        let result = self.0.table(db, table, caller, asked).await;
        record(Check::Table, timer, result)
    }

    async fn function(
        &self,
        db: &mut PgSession,
        org: &OrgId,
        name: &str,
        caller: &Principal,
    ) -> Result<(), TableError> {
        let timer = Timer::start();
        let result = self.0.function(db, org, name, caller).await;
        record(Check::Function, timer, result)
    }

    async fn readable(
        &self,
        db: &mut PgSession,
        caller: &Principal,
        ids: &[[u8; 16]],
    ) -> Result<BTreeSet<[u8; 16]>, TableError> {
        let timer = Timer::start();
        let result = self.0.readable(db, caller, ids).await;
        record(Check::Readable, timer, result)
    }

    async fn callable(
        &self,
        db: &mut PgSession,
        caller: &Principal,
        names: &[String],
    ) -> Result<BTreeSet<String>, TableError> {
        let timer = Timer::start();
        let result = self.0.callable(db, caller, names).await;
        record(Check::Callable, timer, result)
    }
}

struct TimedAuthority(Arc<dyn OrgAuthority>);

#[async_trait]
impl OrgAuthority for TimedAuthority {
    async fn role(&self, org: &OrgId, caller: &Principal) -> Result<Option<OrgRole>, Refusal> {
        let timer = Timer::start();
        record_refusal(Check::Role, timer, self.0.role(org, caller).await)
    }

    async fn org_writer(&self, org: &OrgId, caller: &Principal) -> Result<bool, Refusal> {
        let timer = Timer::start();
        let result = self.0.org_writer(org, caller).await;
        let decision = match &result {
            Ok(true) => Decision::Granted,
            Ok(false) => Decision::Denied,
            Err(refusal) => Decision::of::<()>(&Err(refusal.error.clone())),
        };
        checked(Check::OrgWriter, timer, decision);
        result
    }

    async fn whoami(&self, org: &OrgId, caller: &Principal) -> Result<serde_json::Value, Refusal> {
        let timer = Timer::start();
        record_refusal(Check::Whoami, timer, self.0.whoami(org, caller).await)
    }

    async fn can_create(
        &self,
        org: &OrgId,
        caller: &Principal,
        dataset: &str,
    ) -> Result<bool, Refusal> {
        let timer = Timer::start();
        let result = self.0.can_create(org, caller, dataset).await;
        let decision = match &result {
            Ok(true) => Decision::Granted,
            Ok(false) => Decision::Denied,
            Err(refusal) => Decision::of::<()>(&Err(refusal.error.clone())),
        };
        checked(Check::Create, timer, decision);
        result
    }

    async fn make_source_writer(
        &self,
        org: &OrgId,
        caller: &Principal,
        w: &NewSourceWriter<'_>,
    ) -> Result<(), Refusal> {
        let timer = Timer::start();
        let result = self.0.make_source_writer(org, caller, w).await;
        record_refusal(Check::MakeSource, timer, result)
    }

    async fn remove_source_writer(
        &self,
        org: &OrgId,
        caller: &Principal,
        id: &SourceId,
    ) -> Result<(), Refusal> {
        let timer = Timer::start();
        let result = self.0.remove_source_writer(org, caller, id).await;
        record_refusal(Check::RemoveSource, timer, result)
    }

    async fn source_standing(
        &self,
        org: &OrgId,
        caller: &Principal,
        id: &SourceId,
    ) -> Result<SourceStanding, Refusal> {
        let timer = Timer::start();
        let result = self.0.source_standing(org, caller, id).await;
        record_refusal(Check::Standing, timer, result)
    }

    async fn sweep_source_writers(
        &self,
        org: &OrgId,
        caller: &Principal,
    ) -> Result<Vec<SourceId>, Refusal> {
        let timer = Timer::start();
        let result = self.0.sweep_source_writers(org, caller).await;
        record_refusal(Check::Sweep, timer, result)
    }

    async fn list_source_writers(
        &self,
        org: &OrgId,
        caller: &Principal,
        page: Page,
    ) -> Result<Vec<SourceWriterRow>, Refusal> {
        let timer = Timer::start();
        let result = self.0.list_source_writers(org, caller, page).await;
        record_refusal(Check::ListSources, timer, result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::checks;

    struct Refusing;

    #[async_trait]
    impl OrgAuthority for Refusing {
        async fn role(&self, _: &OrgId, _: &Principal) -> Result<Option<OrgRole>, Refusal> {
            Err(Refusal {
                error: TableError::NotFound,
                schema_revision: None,
                token_decoded: false,
            })
        }
        async fn org_writer(&self, _: &OrgId, _: &Principal) -> Result<bool, Refusal> {
            Ok(false)
        }
        async fn whoami(&self, _: &OrgId, _: &Principal) -> Result<serde_json::Value, Refusal> {
            Ok(serde_json::Value::Null)
        }
    }

    #[tokio::test]
    async fn authz_timing_counts_grants_and_denials() {
        let authority = timed_authority(Arc::new(Refusing));
        let org = OrgId::new("acme");
        let caller = Principal {
            principal: "ana".into(),
            via: None,
            key: None,
            superadmin: false,
            token_role: None,
        };
        let (denied, writer) = (
            checks(Check::Role, Decision::Denied),
            checks(Check::OrgWriter, Decision::Denied),
        );
        assert!(authority.role(&org, &caller).await.is_err());
        assert!(!authority.org_writer(&org, &caller).await.unwrap());
        assert_eq!(checks(Check::Role, Decision::Denied), denied + 1);
        assert_eq!(checks(Check::OrgWriter, Decision::Denied), writer + 1);
    }

    /// Answers every source method, so a wrapper that kept a default would show.
    struct Sources;

    fn source_id() -> SourceId {
        SourceId::parse("abcd1234").expect("an id")
    }

    #[async_trait]
    impl OrgAuthority for Sources {
        async fn role(&self, _: &OrgId, _: &Principal) -> Result<Option<OrgRole>, Refusal> {
            Ok(None)
        }
        async fn org_writer(&self, _: &OrgId, _: &Principal) -> Result<bool, Refusal> {
            Ok(false)
        }
        async fn whoami(&self, _: &OrgId, _: &Principal) -> Result<serde_json::Value, Refusal> {
            Ok(serde_json::Value::Null)
        }
        async fn make_source_writer(
            &self,
            _: &OrgId,
            _: &Principal,
            _: &NewSourceWriter<'_>,
        ) -> Result<(), Refusal> {
            Ok(())
        }
        async fn remove_source_writer(
            &self,
            _: &OrgId,
            _: &Principal,
            _: &SourceId,
        ) -> Result<(), Refusal> {
            Ok(())
        }
        async fn source_standing(
            &self,
            _: &OrgId,
            _: &Principal,
            _: &SourceId,
        ) -> Result<SourceStanding, Refusal> {
            Ok(SourceStanding {
                tables: Vec::new(),
                dataset: "sales".to_owned(),
                creator: "user:ana".to_owned(),
                creator_state: crate::authz::CreatorState::Active,
                writer: true,
            })
        }
        async fn sweep_source_writers(
            &self,
            _: &OrgId,
            _: &Principal,
        ) -> Result<Vec<SourceId>, Refusal> {
            Ok(vec![source_id()])
        }
        async fn list_source_writers(
            &self,
            _: &OrgId,
            _: &Principal,
            _: Page,
        ) -> Result<Vec<SourceWriterRow>, Refusal> {
            Ok(Vec::new())
        }
    }

    /// The wrapper passes each source method to the authority it wraps and counts it.
    #[tokio::test]
    async fn authz_timing_forwards_and_counts_the_source_methods() {
        let authority = timed_authority(Arc::new(Sources));
        let (org, id) = (OrgId::new("acme"), source_id());
        let caller = Principal::user("ana", false).expect("an id");
        let w = NewSourceWriter {
            id: &id,
            dataset: "sales",
            tables: &[],
            unclaimed: std::time::Duration::from_secs(60),
            creator: None,
        };
        let page = Page {
            offset: 0,
            limit: Some(1),
        };
        let checks_now = || {
            [
                Check::MakeSource,
                Check::RemoveSource,
                Check::Standing,
                Check::Sweep,
                Check::ListSources,
            ]
            .map(|check| checks(check, Decision::Granted))
        };
        let before = checks_now();
        assert_eq!(
            authority.make_source_writer(&org, &caller, &w).await,
            Ok(())
        );
        assert_eq!(
            authority.remove_source_writer(&org, &caller, &id).await,
            Ok(())
        );
        assert!(authority.source_standing(&org, &caller, &id).await.is_ok());
        assert_eq!(
            authority.sweep_source_writers(&org, &caller).await,
            Ok(vec![id.clone()])
        );
        assert_eq!(
            authority.list_source_writers(&org, &caller, page).await,
            Ok(Vec::new())
        );
        let after = checks_now();
        for (was, is) in before.iter().zip(after) {
            assert_eq!(is, was + 1);
        }
    }
}
