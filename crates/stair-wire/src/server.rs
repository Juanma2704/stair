// SPDX-License-Identifier: Apache-2.0
//! The server's facts in a `whoami` reply (AM-4).

use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct ServerFacts {
    pub version: String,
    pub features: Vec<Feature>,
    pub limits: ServerLimits,
}

/// A server feature. `Other` holds a name this crate does not know (PD16).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Feature {
    Files,
    Lake,
    Other(String),
}

impl Feature {
    const KNOWN: [Self; 2] = [Self::Files, Self::Lake];

    pub fn as_str(&self) -> &str {
        match self {
            Self::Files => "files",
            Self::Lake => "lake",
            Self::Other(name) => name,
        }
    }

    pub fn parse(name: &str) -> Feature {
        Self::KNOWN
            .into_iter()
            .find(|known| known.as_str() == name)
            .unwrap_or_else(|| Self::Other(name.to_owned()))
    }
}

text_serde!(Feature, open);

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct ServerLimits {
    pub max_rows: u64,
    pub max_body_rows: u64,
    pub max_body_bytes: u64,
    pub max_in_list: u64,
}

/// The `whoami` keys every implementation writes. Read side only: other keys are ignored, and a
/// server older than AM-4 sends no `server`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct WhoamiCommon {
    pub principal: String,
    pub superadmin: bool,
    pub role: Option<String>,
    #[serde(default)]
    pub server: Option<ServerFacts>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_whoami_with_server_facts() {
        let body = r#"{"principal":"p","superadmin":false,"role":"admin","server":{"version":"0.1.0","features":["files","lake"],"limits":{"max_rows":1000,"max_body_rows":500,"max_body_bytes":1048576,"max_in_list":100}}}"#;
        let parsed: WhoamiCommon = serde_json::from_str(body).unwrap();
        let server = parsed.server.as_ref().unwrap();
        assert_eq!(server.features, [Feature::Files, Feature::Lake]);
        assert_eq!(serde_json::to_string(&parsed).unwrap(), body);
    }

    #[test]
    fn unknown_feature_reads_into_other_and_writes_back() {
        let parsed: Feature = serde_json::from_str("\"arrow\"").unwrap();
        assert_eq!(parsed, Feature::Other("arrow".to_owned()));
        assert_eq!(serde_json::to_string(&parsed).unwrap(), "\"arrow\"");
        assert_eq!(Feature::parse("lake"), Feature::Lake);
    }

    #[test]
    fn unknown_whoami_keys_are_ignored_and_no_server_reads_none() {
        let body = r#"{"principal":"p","superadmin":true,"role":null,"right":"admin","grants":[]}"#;
        let parsed: WhoamiCommon = serde_json::from_str(body).unwrap();
        assert_eq!(parsed.server, None);
        assert_eq!(parsed.role, None);
        assert!(parsed.superadmin);
    }
}
