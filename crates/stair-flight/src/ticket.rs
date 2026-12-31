// SPDX-License-Identifier: Apache-2.0
use prost::Message;

use crate::error::RpcError;

/// Self-contained `{org, sql}` ticket. Opaque to clients. One encoding.
#[derive(Clone, PartialEq, Message)]
pub(crate) struct QueryTicket {
    #[prost(string, tag = "1")]
    pub(crate) org: String,
    #[prost(string, tag = "2")]
    pub(crate) sql: String,
}

impl QueryTicket {
    pub(crate) fn encode(&self) -> Vec<u8> {
        Message::encode_to_vec(self)
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, RpcError> {
        Message::decode(bytes).map_err(|_| RpcError::MalformedTicket)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tonic::Code;

    #[test]
    fn f10_ticket_round_trip_and_garbage() {
        let ticket = QueryTicket {
            org: "acme".into(),
            sql: "SELECT 1".into(),
        };
        let decoded = QueryTicket::decode(&ticket.encode()).expect("round-trip");
        assert_eq!(decoded.org, "acme");
        assert_eq!(decoded.sql, "SELECT 1");

        let status = QueryTicket::decode(&[0xff; 8])
            .expect_err("garbage")
            .into_status("do_get", None);
        assert_eq!(status.code(), Code::InvalidArgument);
    }
}
