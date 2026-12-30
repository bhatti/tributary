// SPDX-License-Identifier: AGPL-3.0-or-later

//! Identifier newtypes (design rule 3: parse, don't validate). A `SinkId` cannot be passed
//! where a `SourceId` is expected, and holding one proves the text was valid.

use std::fmt;

/// Why a string is not a valid identifier.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum IdError {
    /// The text is empty.
    #[error("identifier is empty")]
    Empty,
    /// The text is longer than 63 characters.
    #[error("identifier is {0} characters; the limit is 63")]
    TooLong(usize),
    /// The first character is not a lowercase ASCII letter.
    #[error("identifier must start with a lowercase letter, got {0:?}")]
    BadStart(char),
    /// A later character is not a lowercase letter, digit, `_` or `-`.
    #[error("identifier contains invalid character {0:?}")]
    BadChar(char),
}

fn check(s: &str) -> Result<(), IdError> {
    let mut chars = s.chars();
    let first = chars.next().ok_or(IdError::Empty)?;
    if !first.is_ascii_lowercase() {
        return Err(IdError::BadStart(first));
    }
    if s.len() > 63 {
        return Err(IdError::TooLong(s.len()));
    }
    match chars.find(|c| !(c.is_ascii_lowercase() || c.is_ascii_digit() || *c == '_' || *c == '-'))
    {
        Some(bad) => Err(IdError::BadChar(bad)),
        None => Ok(()),
    }
}

macro_rules! id_type {
    ($(#[$m:meta])* $name:ident) => {
        $(#[$m])*
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
        pub struct $name(String);

        impl $name {
            /// Validates and wraps `raw`.
            pub fn parse(raw: &str) -> Result<Self, IdError> {
                check(raw)?;
                Ok(Self(raw.to_owned()))
            }
            /// The validated text.
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

id_type!(
    /// Identifier of a configured source.
    SourceId
);
id_type!(
    /// Identifier of a configured sink.
    SinkId
);
id_type!(
    /// Identifier of a configured pipeline.
    PipelineId
);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_the_documented_shape() {
        assert_eq!(SourceId::parse("in-1_a").unwrap().as_str(), "in-1_a");
    }

    #[test]
    fn rejects_each_way_of_being_wrong_with_a_named_reason() {
        assert_eq!(SinkId::parse(""), Err(IdError::Empty));
        assert_eq!(SinkId::parse("9a"), Err(IdError::BadStart('9')));
        assert_eq!(SinkId::parse("aB"), Err(IdError::BadChar('B')));
        assert_eq!(SinkId::parse(&"a".repeat(64)), Err(IdError::TooLong(64)));
        assert!(SinkId::parse(&"a".repeat(63)).is_ok());
    }
}
