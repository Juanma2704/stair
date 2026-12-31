// SPDX-License-Identifier: Apache-2.0
//! Kind-discriminant factory. The first JSON object key selects the inner factory.

use std::collections::BTreeMap;

use crate::task::{BuiltTask, InstanceDesc, SpecBytes, SpecError, TaskFactory};

/// Routes `{"Sink": …}` / `{"Batch": …}` to a factory registered in [`crate::run`].
pub(crate) struct KindRouter {
    by_kind: BTreeMap<&'static str, Box<dyn TaskFactory>>,
}

impl KindRouter {
    pub(crate) fn new() -> Self {
        Self {
            by_kind: BTreeMap::new(),
        }
    }

    pub(crate) fn register(&mut self, kind: &'static str, factory: Box<dyn TaskFactory>) {
        self.by_kind.insert(kind, factory);
    }
}

impl TaskFactory for KindRouter {
    fn build(&self, spec: &SpecBytes, inst: &InstanceDesc) -> Result<BuiltTask, SpecError> {
        let kind = discriminant(spec)?;
        let factory = self
            .by_kind
            .get(kind.as_str())
            .ok_or_else(|| SpecError::new(format!("unknown task kind {kind}")))?;
        factory.build(spec, inst)
    }
}

fn discriminant(spec: &SpecBytes) -> Result<String, SpecError> {
    let value: serde_json::Value = serde_json::from_slice(spec)
        .map_err(|e| SpecError::new(format!("invalid spec blob: {e}")))?;
    // A unit variant (`TaskSpec::Batch`) serializes as its bare name.
    if let Some(kind) = value.as_str() {
        return Ok(kind.to_owned());
    }
    let obj = value
        .as_object()
        .ok_or_else(|| SpecError::new("spec blob is not an object"))?;
    obj.keys()
        .next()
        .cloned()
        .ok_or_else(|| SpecError::new("empty spec blob"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::task::{BuiltTask, InstanceDesc, SpecBytes, SpecError, TaskFactory};
    use bytes::Bytes;
    use stair_control::ids::TaskId;

    struct Stub;

    impl TaskFactory for Stub {
        fn build(&self, _spec: &SpecBytes, _inst: &InstanceDesc) -> Result<BuiltTask, SpecError> {
            Err(SpecError::new("stub"))
        }
    }

    fn inst() -> InstanceDesc {
        InstanceDesc {
            task_id: TaskId::from_packed(1),
            instance_idx: 0,
            org: crate::task::OrgId::new("acme"),
            config_blob: Bytes::new(),
        }
    }

    #[test]
    fn unknown_kind_is_spec_error() {
        let mut router = KindRouter::new();
        router.register("Sink", Box::new(Stub));
        router.register("Batch", Box::new(Stub));
        let Err(err) = router.build(&Bytes::from_static(br#"{"Unknown":{}}"#), &inst()) else {
            panic!("unknown kind should fail");
        };
        assert!(err.to_string().contains("unknown task kind"));
    }

    #[test]
    fn a_unit_variant_spec_routes_by_its_bare_name() {
        let mut router = KindRouter::new();
        router.register("Batch", Box::new(Stub));
        let Err(err) = router.build(&Bytes::from_static(br#""Batch""#), &inst()) else {
            panic!("stub should fail");
        };
        assert_eq!(err.to_string(), "stub", "routed to the Batch factory");
    }

    #[test]
    fn routes_to_registered_kind() {
        let mut router = KindRouter::new();
        router.register("Sink", Box::new(Stub));
        router.register("Batch", Box::new(Stub));
        let Err(err) = router.build(
            &Bytes::from_static(br#"{"Sink":{"topic":"t","destination":"w"}}"#),
            &inst(),
        ) else {
            panic!("stub should fail");
        };
        assert_eq!(err.to_string(), "stub");
    }
}
