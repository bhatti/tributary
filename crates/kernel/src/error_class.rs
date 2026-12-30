// SPDX-License-Identifier: AGPL-3.0-or-later
//! One taxonomy for every error: the proto [`ErrorClass`]. Rust error enums keep their variants and
//! causes for logs and messages; this trait is how an API maps them to a status, a retry decision
//! or a bounded `reason` metric label without a second `match` per call site.

pub use tributary_proto::common::v1::ErrorClass;

use crate::{ComposeError, IdError};

/// An error that knows its class.
pub trait Classify {
    /// How callers should react to this error.
    fn class(&self) -> ErrorClass;
}

/// The bounded, lowercase label of a class (a metric `reason` value).
pub fn label(class: ErrorClass) -> &'static str {
    match class {
        ErrorClass::ErrorClassUnspecified => "unspecified",
        ErrorClass::ErrorClassTransient => "transient",
        ErrorClass::ErrorClassPermanent => "permanent",
        ErrorClass::ErrorClassValidation => "validation",
        ErrorClass::ErrorClassUnauthorized => "unauthorized",
        ErrorClass::ErrorClassConflict => "conflict",
        ErrorClass::ErrorClassNotFound => "not_found",
        ErrorClass::ErrorClassFailedPrecondition => "failed_precondition",
        ErrorClass::ErrorClassInternal => "internal",
    }
}

impl Classify for IdError {
    fn class(&self) -> ErrorClass {
        ErrorClass::ErrorClassValidation
    }
}

impl Classify for ComposeError {
    fn class(&self) -> ErrorClass {
        match self {
            ComposeError::Conflict { .. } => ErrorClass::ErrorClassConflict,
            ComposeError::BadSelectorKey(_)
            | ComposeError::BadOperator(_)
            | ComposeError::MissingParam(_)
            | ComposeError::UnknownParam(_) => ErrorClass::ErrorClassValidation,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn composition_and_id_errors_are_validation_except_a_clash() {
        assert_eq!(IdError::Empty.class(), ErrorClass::ErrorClassValidation);
        assert_eq!(
            ComposeError::MissingParam("x".into()).class(),
            ErrorClass::ErrorClassValidation
        );
        assert_eq!(
            label(ErrorClass::ErrorClassFailedPrecondition),
            "failed_precondition"
        );
    }
}
