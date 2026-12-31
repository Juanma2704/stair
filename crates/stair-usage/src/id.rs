// SPDX-License-Identifier: Apache-2.0
//! Fixed event ids (architecture D3): a resend of one fact carries the same id.
//!
//! Each id is a uuid5 over the JSON of one key struct. The fields are declared in alphabetical
//! order, so the bytes do not depend on `serde_json` features.

use serde::Serialize;
use uuid::Uuid;

use crate::event::{InstanceId, OrgId, Subject, Timestamp};
use crate::unit::Unit;

/// `uuid5(NAMESPACE_URL, "https://radian.dev/ns/usage/p20.1")`.
pub const P20_NAMESPACE: Uuid = Uuid::from_u128(0x2637_071c_794b_5808_a5ee_7072_6528_5fe0);

#[must_use]
pub fn requests_id(producer: &InstanceId, org: &OrgId, window_start: Timestamp) -> Uuid {
    #[derive(Serialize)]
    struct Key<'a> {
        instance: Uuid,
        org: &'a str,
        unit: &'static str,
        window_start_us: i64,
    }
    uuid5(&Key {
        instance: producer.as_uuid(),
        org: org.as_str(),
        unit: Unit::Requests.as_str(),
        window_start_us: window_start.timestamp_micros(),
    })
}

/// One id per run and view, so a view that refreshes again because its run was interrupted is
/// billed once (P12.46 SA14).
#[must_use]
pub fn view_refresh_id(run_id: Uuid, view: &str) -> Uuid {
    #[derive(Serialize)]
    struct Key<'a> {
        run_id: Uuid,
        unit: &'static str,
        view: &'a str,
    }
    uuid5(&Key {
        run_id,
        unit: Unit::WorkflowSeconds.as_str(),
        view,
    })
}

/// One id per org, unit, subject and UTC hour: any instant inside `hour` gives the same id.
#[must_use]
pub fn storage_id(org: &OrgId, unit: Unit, subject: &Subject, hour: Timestamp) -> Uuid {
    #[derive(Serialize)]
    struct Key<'a> {
        hour: i64,
        org: &'a str,
        subject: String,
        unit: &'static str,
    }
    uuid5(&Key {
        hour: hour.timestamp().div_euclid(3600),
        org: org.as_str(),
        subject: subject.to_string(),
        unit: unit.as_str(),
    })
}

fn uuid5(key: &impl Serialize) -> Uuid {
    let json = serde_json::to_vec(key).expect("string, integer and byte fields always serialize");
    Uuid::new_v5(&P20_NAMESPACE, &json)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::TableId;

    fn at(seconds: i64) -> Timestamp {
        Timestamp::from_timestamp(seconds, 0).expect("test time")
    }

    #[test]
    fn id_namespace_is_derived_from_the_p20_1_url() {
        assert_eq!(
            P20_NAMESPACE,
            Uuid::new_v5(&Uuid::NAMESPACE_URL, b"https://radian.dev/ns/usage/p20.1")
        );
    }

    #[test]
    fn id_requests_is_stable_and_keyed_on_instance_org_and_window() {
        let (instance, org) = (InstanceId::random(), OrgId::new("acme"));
        let id = requests_id(&instance, &org, at(300));
        assert_eq!(id, requests_id(&instance, &org, at(300)));
        assert_ne!(id, requests_id(&instance, &org, at(600)));
        assert_ne!(id, requests_id(&instance, &OrgId::new("acmf"), at(300)));
        assert_ne!(id, requests_id(&InstanceId::random(), &org, at(300)));
    }

    #[test]
    fn view_refresh_id_is_stable_and_keyed_on_run_and_view() {
        let run = Uuid::from_u128(7);
        let id = view_refresh_id(run, "daily");
        assert_eq!(id, view_refresh_id(run, "daily"));
        assert_ne!(id, run);
        assert_ne!(id, view_refresh_id(run, "weekly"));
        assert_ne!(id, view_refresh_id(Uuid::from_u128(8), "daily"));
    }

    #[test]
    fn id_storage_is_per_unit_subject_and_utc_hour() {
        let org = OrgId::new("acme");
        let table = Subject::Table(TableId(Uuid::from_u128(1)));
        let id = storage_id(&org, Unit::StorageLakeBytes, &table, at(3600));
        assert_eq!(
            id,
            storage_id(&org, Unit::StorageLakeBytes, &table, at(7199))
        );
        assert_ne!(
            id,
            storage_id(&org, Unit::StorageLakeBytes, &table, at(7200))
        );
        assert_ne!(
            id,
            storage_id(&org, Unit::StorageFilesBytes, &table, at(3600))
        );
        assert_ne!(
            id,
            storage_id(&org, Unit::StorageLakeBytes, &Subject::Files, at(3600))
        );
    }
}
