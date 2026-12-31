// SPDX-License-Identifier: Apache-2.0
//! One entry of the function list (`GET /functions`).

use serde::{Deserialize, Serialize};

use crate::ColumnType;

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct FunctionDescription {
    pub name: String,
    pub params: Vec<FunctionParam>,
    pub returns: FunctionReturns,
    pub volatility: Volatility,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct FunctionParam {
    pub name: String,
    #[serde(rename = "type")]
    pub ty: ColumnType,
    pub has_default: bool,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum FunctionReturns {
    Rows {
        columns: Vec<ReturnColumn>,
    },
    Scalar {
        #[serde(rename = "type")]
        ty: ColumnType,
    },
    Void,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct ReturnColumn {
    pub name: String,
    #[serde(rename = "type")]
    pub ty: String,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum Volatility {
    Immutable,
    Stable,
    Volatile,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_function_list_entries() {
        for entry in [
            r#"{"name":"top","params":[{"name":"n","type":"integer","has_default":true}],"returns":{"kind":"rows","columns":[{"name":"id","type":"int8"}]},"volatility":"stable"}"#,
            r#"{"name":"total","params":[],"returns":{"kind":"scalar","type":"double precision"},"volatility":"immutable"}"#,
            r#"{"name":"bump","params":[],"returns":{"kind":"void"},"volatility":"volatile"}"#,
        ] {
            let parsed: FunctionDescription = serde_json::from_str(entry).unwrap();
            assert_eq!(serde_json::to_string(&parsed).unwrap(), entry);
        }
    }

    #[test]
    fn round_trip_volatility_in_snake_case() {
        for (volatility, json) in [
            (Volatility::Immutable, "\"immutable\""),
            (Volatility::Stable, "\"stable\""),
            (Volatility::Volatile, "\"volatile\""),
        ] {
            assert_eq!(serde_json::to_string(&volatility).unwrap(), json);
            assert_eq!(
                serde_json::from_str::<Volatility>(json).unwrap(),
                volatility
            );
        }
    }
}
