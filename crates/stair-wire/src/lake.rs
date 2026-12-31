// SPDX-License-Identifier: Apache-2.0
//! The per-row outcomes of a Lake write.

use serde::{Deserialize, Serialize};

use crate::RetryClass;

/// The `status` of a row that was stored. Any other status is an error code.
pub const APPENDED: &str = "appended";

/// One row's outcome: `hint` only on a row that was not appended.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct LakeRowOutcome {
    pub index: u64,
    pub status: String,
    pub retryable: Option<RetryClass>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_lake_outcomes_keep_key_order() {
        let body = r#"[{"index":0,"status":"appended","retryable":null},{"index":1,"status":"backpressure","retryable":"yes","hint":"h"}]"#;
        let parsed: Vec<LakeRowOutcome> = serde_json::from_str(body).unwrap();
        assert_eq!(parsed[0].status, APPENDED);
        assert_eq!(parsed[1].retryable, Some(RetryClass::Yes));
        assert_eq!(serde_json::to_string(&parsed).unwrap(), body);
    }
}
