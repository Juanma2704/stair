// SPDX-License-Identifier: Apache-2.0
//! Filter operators, as a query string and describe name them.

/// A filter operator. `Other` holds a name this crate does not know, so a newer server's
/// operator still reads (PD16).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Operator {
    Eq,
    Neq,
    Gt,
    Gte,
    Lt,
    Lte,
    In,
    Like,
    Ilike,
    Is,
    Not,
    Other(String),
}

impl Operator {
    const KNOWN: [Self; 11] = [
        Self::Eq,
        Self::Neq,
        Self::Gt,
        Self::Gte,
        Self::Lt,
        Self::Lte,
        Self::In,
        Self::Like,
        Self::Ilike,
        Self::Is,
        Self::Not,
    ];

    pub fn as_str(&self) -> &str {
        match self {
            Self::Eq => "eq",
            Self::Neq => "neq",
            Self::Gt => "gt",
            Self::Gte => "gte",
            Self::Lt => "lt",
            Self::Lte => "lte",
            Self::In => "in",
            Self::Like => "like",
            Self::Ilike => "ilike",
            Self::Is => "is",
            Self::Not => "not",
            Self::Other(name) => name,
        }
    }

    pub fn parse(name: &str) -> Operator {
        Self::KNOWN
            .into_iter()
            .find(|known| known.as_str() == name)
            .unwrap_or_else(|| Self::Other(name.to_owned()))
    }
}

text_serde!(Operator, open);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_operator_names_the_server_reads() {
        let names = [
            "eq", "neq", "gt", "gte", "lt", "lte", "in", "like", "ilike", "is", "not",
        ];
        for (operator, name) in Operator::KNOWN.into_iter().zip(names) {
            let json = format!("\"{name}\"");
            assert_eq!(serde_json::to_string(&operator).unwrap(), json);
            assert_eq!(serde_json::from_str::<Operator>(&json).unwrap(), operator);
        }
    }

    #[test]
    fn unknown_operator_reads_into_other_and_writes_back() {
        let parsed: Operator = serde_json::from_str("\"cs\"").unwrap();
        assert_eq!(parsed, Operator::Other("cs".to_owned()));
        assert_eq!(serde_json::to_string(&parsed).unwrap(), "\"cs\"");
        assert_eq!(Operator::parse("eq"), Operator::Eq);
        assert_eq!(Operator::parse("EQ"), Operator::Other("EQ".to_owned()));
    }
}
