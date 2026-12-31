// SPDX-License-Identifier: Apache-2.0
use tonic::metadata::MetadataMap;

use crate::error::RpcError;

/// Org metadata key. Read on `GetFlightInfo` only.
pub(crate) const ORG_HEADER: &str = "stair-org";

/// Exactly one ASCII `stair-org` value.
pub(crate) fn parse_org(metadata: &MetadataMap) -> Result<String, RpcError> {
    let mut values = metadata.get_all(ORG_HEADER).iter();
    let Some(first) = values.next() else {
        return Err(RpcError::MissingOrgHeader);
    };
    if values.next().is_some() {
        return Err(RpcError::RepeatedOrgHeader);
    }
    org_from_bytes(first.as_bytes())
}

fn org_from_bytes(bytes: &[u8]) -> Result<String, RpcError> {
    if bytes.is_empty() {
        return Err(RpcError::EmptyOrgHeader);
    }
    if !bytes.is_ascii() {
        return Err(RpcError::NonAsciiOrgHeader);
    }
    Ok(bytes.iter().map(|&b| b as char).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::Code;
    use tonic::metadata::MetadataValue;

    fn status_for(md: &MetadataMap) -> tonic::Status {
        parse_org(md)
            .expect_err("header must fail")
            .into_status("get_flight_info", None)
    }

    #[test]
    fn f8_missing_repeated_empty_non_ascii_org_header() {
        let mut missing = MetadataMap::new();
        assert_eq!(status_for(&missing).code(), Code::InvalidArgument, "absent");
        assert!(
            status_for(&missing).message().contains(ORG_HEADER),
            "message names the header"
        );

        missing.append(ORG_HEADER, MetadataValue::from_static("acme"));
        missing.append(ORG_HEADER, MetadataValue::from_static("other"));
        assert_eq!(
            status_for(&missing).code(),
            Code::InvalidArgument,
            "repeated"
        );

        let mut empty = MetadataMap::new();
        empty.insert(ORG_HEADER, MetadataValue::from_static(""));
        assert_eq!(status_for(&empty).code(), Code::InvalidArgument, "empty");

        let non_ascii = org_from_bytes("café".as_bytes()).expect_err("non-ASCII");
        assert_eq!(
            non_ascii.into_status("get_flight_info", None).code(),
            Code::InvalidArgument,
            "non-ASCII"
        );

        let mut ok = MetadataMap::new();
        ok.insert(ORG_HEADER, MetadataValue::from_static("acme"));
        assert_eq!(parse_org(&ok).expect("one ASCII value"), "acme");
    }
}
