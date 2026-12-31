// SPDX-License-Identifier: Apache-2.0
//! The body of an `LrKind::Table` definition (P7.15B D2, pass 17): a versioned
//! prost message, encoded by the NAMES planner and decoded only here. Write
//! mode and key live in `FrozenSchema.TableMeta`, never in this body.

use prost::Message;

use super::TableReadError;

/// The only body version this crate reads and writes.
pub const BODY_VERSION: u32 = 1;

const RETIRED_LAKE_PRODUCER: i32 = 4;

/// The table kind: where its rows live.
#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum TableKind {
    Unspecified = 0,
    Operational = 1,
    Lake = 2,
}

/// How a Lake table is produced. Lake only.
/// Wire value 4 is retired and must never be reused.
#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum LakeProducer {
    Unspecified = 0,
    Parse = 1,
    KafkaTopic = 2,
    Batch = 3,
}

/// Lake read isolation. Lake only.
#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
pub enum LakeIsolation {
    Unspecified = 0,
    Snapshot = 1,
}

/// A Postgres relation allocated for an Operational table.
#[derive(Clone, PartialEq, Eq, Message)]
pub struct PgRelation {
    #[prost(string, tag = "1")]
    pub schema: String,
    #[prost(string, tag = "2")]
    pub table: String,
}

/// The allocated physical name (program § 2.10): one per body.
#[derive(Clone, PartialEq, Eq, prost::Oneof)]
pub enum Physical {
    /// Operational: the Postgres relation.
    #[prost(message, tag = "6")]
    Relation(PgRelation),
    /// Lake: the stream name the catalog derives from the table id.
    #[prost(string, tag = "7")]
    Stream(String),
}

#[derive(Clone, PartialEq, Eq, Message)]
pub struct TableDefinitionBody {
    #[prost(uint32, tag = "1")]
    pub v: u32,
    #[prost(enumeration = "TableKind", tag = "2")]
    pub kind: i32,
    #[prost(enumeration = "LakeProducer", tag = "3")]
    pub producer: i32,
    #[prost(enumeration = "LakeIsolation", tag = "4")]
    pub isolation: i32,
    #[prost(bool, tag = "5")]
    pub postgres_replica: bool,
    #[prost(oneof = "Physical", tags = "6, 7")]
    pub physical: Option<Physical>,
    /// Lake only: the `ColumnId` the Iceberg table partitions by. Fixed at create (P12.37 PD8).
    #[prost(uint32, optional, tag = "8")]
    pub partition: Option<u32>,
}

impl TableDefinitionBody {
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        Message::encode_to_vec(self)
    }

    /// The one place a stored Table body is read. Every refusal is `Decode`.
    pub fn decode(bytes: &[u8]) -> Result<Self, TableReadError> {
        let mut body =
            <Self as Message>::decode(bytes).map_err(|_| TableReadError::Decode("table body"))?;
        if body.v != BODY_VERSION {
            return Err(TableReadError::Decode("table body version"));
        }
        let kind = TableKind::try_from(body.kind)
            .map_err(|_| TableReadError::Decode("table body kind"))?;
        let physical = body
            .physical
            .as_ref()
            .ok_or(TableReadError::Decode("table body physical"))?;
        let fits = match (kind, physical) {
            (TableKind::Operational, Physical::Relation(_)) => {
                body.producer == 0 && body.isolation == 0 && body.partition.is_none()
            }
            (TableKind::Lake, Physical::Stream(_)) => {
                if body.producer == RETIRED_LAKE_PRODUCER {
                    body.producer = LakeProducer::Unspecified as i32;
                }
                LakeProducer::try_from(body.producer).is_ok()
                    && LakeIsolation::try_from(body.isolation).is_ok()
            }
            (TableKind::Unspecified, _) => {
                return Err(TableReadError::Decode("table body kind"));
            }
            _ => false,
        };
        if fits {
            Ok(body)
        } else {
            Err(TableReadError::Decode("table body shape"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn operational() -> TableDefinitionBody {
        TableDefinitionBody {
            v: BODY_VERSION,
            kind: TableKind::Operational as i32,
            producer: 0,
            isolation: 0,
            postgres_replica: false,
            partition: None,
            physical: Some(Physical::Relation(PgRelation {
                schema: "public".into(),
                table: "orders".into(),
            })),
        }
    }

    fn lake() -> TableDefinitionBody {
        TableDefinitionBody {
            v: BODY_VERSION,
            kind: TableKind::Lake as i32,
            producer: LakeProducer::KafkaTopic as i32,
            isolation: LakeIsolation::Snapshot as i32,
            postgres_replica: true,
            partition: None,
            physical: Some(Physical::Stream("s1".into())),
        }
    }

    fn refused(body: &TableDefinitionBody) -> bool {
        matches!(
            TableDefinitionBody::decode(&body.encode()),
            Err(TableReadError::Decode(_))
        )
    }

    #[test]
    fn valid_bodies_round_trip() {
        for body in [operational(), lake()] {
            assert_eq!(TableDefinitionBody::decode(&body.encode()).unwrap(), body);
        }
    }

    #[test]
    fn retired_producer_defaults() {
        let body = TableDefinitionBody {
            producer: 4,
            ..lake()
        };
        let decoded = TableDefinitionBody::decode(&body.encode()).unwrap();
        assert_eq!(decoded.producer, LakeProducer::Unspecified as i32);
        assert!(refused(&TableDefinitionBody {
            producer: 5,
            ..body
        }));
    }

    #[test]
    fn unknown_version_is_refused() {
        assert!(refused(&TableDefinitionBody {
            v: 2,
            ..operational()
        }));
        assert!(refused(&TableDefinitionBody {
            v: 0,
            ..operational()
        }));
    }

    #[test]
    fn garbage_bytes_are_refused() {
        assert!(matches!(
            TableDefinitionBody::decode(&[0xff, 0xff, 0xff]),
            Err(TableReadError::Decode(_))
        ));
        let bytes = operational().encode();
        assert!(matches!(
            TableDefinitionBody::decode(&bytes[..bytes.len() - 1]),
            Err(TableReadError::Decode(_))
        ));
    }

    #[test]
    fn unspecified_owner_is_refused() {
        assert!(refused(&TableDefinitionBody {
            kind: 0,
            ..operational()
        }));
        assert!(refused(&TableDefinitionBody {
            kind: 9,
            ..operational()
        }));
    }

    #[test]
    fn missing_physical_is_refused() {
        assert!(refused(&TableDefinitionBody {
            physical: None,
            ..lake()
        }));
    }

    #[test]
    fn operational_with_lake_fields_is_refused() {
        let producer = LakeProducer::Parse as i32;
        assert!(refused(&TableDefinitionBody {
            producer,
            ..operational()
        }));
        let isolation = LakeIsolation::Snapshot as i32;
        assert!(refused(&TableDefinitionBody {
            isolation,
            ..operational()
        }));
        let physical = Some(Physical::Stream("s".into()));
        assert!(refused(&TableDefinitionBody {
            physical,
            ..operational()
        }));
    }

    #[test]
    fn catalog_partition_round_trips_on_a_lake_body() {
        let body = TableDefinitionBody {
            partition: Some(3),
            ..lake()
        };
        assert_eq!(TableDefinitionBody::decode(&body.encode()).unwrap(), body);
    }

    #[test]
    fn catalog_partition_absent_in_a_body_written_before_the_field_decodes() {
        let lake = [0x08, 1, 0x10, 2, 0x18, 2, 0x3a, 1, b's'];
        assert_eq!(TableDefinitionBody::decode(&lake).unwrap().partition, None);
    }

    #[test]
    fn catalog_partition_on_an_operational_body_is_refused() {
        assert!(refused(&TableDefinitionBody {
            partition: Some(1),
            ..operational()
        }));
    }

    #[test]
    fn lake_with_relation_is_refused() {
        let physical = Some(Physical::Relation(PgRelation::default()));
        assert!(refused(&TableDefinitionBody { physical, ..lake() }));
    }

    #[test]
    fn pre_rename_bytes_decode_to_kind_and_producer() {
        let operational = [0x08, 1, 0x10, 1, 0x32, 0];
        let body = TableDefinitionBody::decode(&operational).unwrap();
        assert_eq!(TableKind::try_from(body.kind), Ok(TableKind::Operational));
        let lake = [0x08, 1, 0x10, 2, 0x18, 2, 0x3a, 1, b's'];
        let body = TableDefinitionBody::decode(&lake).unwrap();
        assert_eq!(TableKind::try_from(body.kind), Ok(TableKind::Lake));
        assert_eq!(
            LakeProducer::try_from(body.producer),
            Ok(LakeProducer::KafkaTopic)
        );
    }

    #[test]
    fn unknown_kind_is_refused() {
        let bytes = [0x08, 1, 0x10, 3, 0x32, 0];
        assert!(matches!(
            TableDefinitionBody::decode(&bytes),
            Err(TableReadError::Decode(_))
        ));
    }
}
