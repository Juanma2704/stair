// SPDX-License-Identifier: Apache-2.0
//! Classified write failure. Never a row, payload, or statement.

use stair_bridge::ObjectName;

use crate::route::DestinationId;
use crate::schema::SchemaDiff;

/// Three-way error algebra. Transient is `Err` so it cannot be ignored.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SinkError {
    /// Retry / backpressure. Maps to handler `NotReady` at P2.6b.
    #[error("transient write error at {destination}: {redacted_message}")]
    Transient {
        /// Which destination failed.
        destination: DestinationId,
        /// SQLSTATE, or empty when the driver gave none.
        sqlstate: String,
        /// Fixed key; never the statement, never a row.
        redacted_message: &'static str,
    },
    /// Fail loudly; never queue.
    #[error("permanent write error at {destination}: {redacted_message}")]
    Permanent {
        /// Which destination failed.
        destination: DestinationId,
        /// SQLSTATE, or empty when the driver gave none.
        sqlstate: String,
        /// Fixed key; never the statement, never a row.
        redacted_message: &'static str,
    },
    /// Incompatible schema. HOLD is per table on [`crate::SchemaState`].
    #[error("schema breaking on {table} at {destination}")]
    SchemaBreaking {
        /// Which destination failed.
        destination: DestinationId,
        /// Held table.
        table: ObjectName,
        /// Column names and logical types only.
        diff: SchemaDiff,
    },
}

#[cfg(test)]
mod tests {
    use stair_bridge::{ColumnName, LogicalType};

    use super::*;
    use crate::route::DestinationId;
    use crate::schema::{ColumnMismatch, SchemaDiff};

    #[test]
    fn display_carries_names_not_row_values() {
        let err = SinkError::Transient {
            destination: DestinationId::new("staging"),
            sqlstate: "08006".into(),
            redacted_message: "connect",
        };
        let text = err.to_string();
        assert!(text.contains("staging"));
        assert!(text.contains("connect"));
        assert!(!text.contains("INSERT"));
        assert!(!text.contains("secret"));

        let err = SinkError::SchemaBreaking {
            destination: DestinationId::new("pg"),
            table: ObjectName::new("orders"),
            diff: SchemaDiff {
                breaking: vec![ColumnMismatch {
                    name: ColumnName::new("n"),
                    from: LogicalType::Varchar,
                    to: LogicalType::BigInt,
                }],
                ..SchemaDiff::default()
            },
        };
        let text = err.to_string();
        assert!(text.contains("orders"));
        assert!(!text.contains("customer@example.com"));
    }
}
