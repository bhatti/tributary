// SPDX-License-Identifier: AGPL-3.0-or-later

//! The set of roles a node plays, parsed once (design rule 2). Only the composition root
//! matches on [`Capability`]; everything else receives what it needs.

use std::collections::BTreeSet;
pub use tributary_proto::config::v1::Capability;

/// A non-empty set of valid capabilities.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Capabilities(BTreeSet<i32>);

/// Why a capability list was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CapabilityError {
    /// No capability was given.
    #[error("at least one capability is required")]
    Empty,
    /// A value is unspecified or not a known capability.
    #[error("unknown capability value {0}")]
    Unknown(i32),
}

impl Capabilities {
    /// Parses the raw enum numbers of a `NodeConfig`.
    pub fn parse(raw: &[i32]) -> Result<Self, CapabilityError> {
        if raw.is_empty() {
            return Err(CapabilityError::Empty);
        }
        for &v in raw {
            match Capability::try_from(v) {
                Ok(Capability::CapabilityUnspecified) | Err(_) => {
                    return Err(CapabilityError::Unknown(v))
                }
                Ok(
                    Capability::CapabilityData
                    | Capability::CapabilityControl
                    | Capability::CapabilityRelay,
                ) => {}
            }
        }
        Ok(Self(raw.iter().copied().collect()))
    }

    /// True if the node plays `c`.
    pub fn has(&self, c: Capability) -> bool {
        self.0.contains(&(c as i32))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_set_and_answers_membership() {
        let c = Capabilities::parse(&[
            Capability::CapabilityData as i32,
            Capability::CapabilityRelay as i32,
        ])
        .unwrap();
        assert!(c.has(Capability::CapabilityData) && c.has(Capability::CapabilityRelay));
        assert!(!c.has(Capability::CapabilityControl));
    }

    #[test]
    fn empty_unspecified_and_unknown_are_refused() {
        assert_eq!(Capabilities::parse(&[]), Err(CapabilityError::Empty));
        assert_eq!(Capabilities::parse(&[0]), Err(CapabilityError::Unknown(0)));
        assert_eq!(
            Capabilities::parse(&[77]),
            Err(CapabilityError::Unknown(77))
        );
    }
}
