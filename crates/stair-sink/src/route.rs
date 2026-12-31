// SPDX-License-Identifier: Apache-2.0
//! Routing name used in [`SinkError`].

use std::fmt;

/// Routing name: `staging`, or a serving destination's qualified name.
///
/// Identifies which destination failed without naming a host or credential.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DestinationId(String);

impl DestinationId {
    /// Wrap `name`.
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    /// Borrow the routing name.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for DestinationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn destination_id_display_is_the_routing_name() {
        assert_eq!(DestinationId::new("staging").to_string(), "staging");
    }
}
