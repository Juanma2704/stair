// SPDX-License-Identifier: Apache-2.0
use std::collections::BTreeMap;
use std::mem;
use std::sync::{Mutex, PoisonError};

use crate::event::{OrgId, RequestClass};

pub(crate) type CountsByOrg = BTreeMap<OrgId, BTreeMap<RequestClass, u64>>;

/// Request counts of the open window.
#[derive(Debug, Default)]
pub struct Counters(Mutex<CountsByOrg>);

impl Counters {
    pub fn add(&self, org: &OrgId, class: RequestClass, n: u64) {
        if n == 0 {
            return;
        }
        let mut counts = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        // Look up first so the common case does not clone the org id.
        let classes = match counts.get_mut(org) {
            Some(classes) => classes,
            None => counts.entry(org.clone()).or_default(),
        };
        *classes.entry(class).or_default() += n;
    }

    /// Every count so far, leaving zero behind.
    pub(crate) fn take(&self) -> CountsByOrg {
        mem::take(&mut *self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}
