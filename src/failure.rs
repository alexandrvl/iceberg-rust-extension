//! Classifies write failures that the HTTP server and the Postgres frontend both surface.
//!
//! The strings are the stable contract already produced by ingest and commit code.
//! HTTP maps them to status codes. Postgres maps them to SQLSTATE.

use iceberg::{Error, ErrorKind};

use crate::commit::{self, COMMIT_STATE_UNKNOWN};

/// A write failure with a stable tag. `None` from [`classify_write_failure`] means the
/// caller should use the generic error kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteFailure {
    CommitUnknown,
    FlushNotCommitted,
    DrainAborted,
    WorkingSetTooLarge,
    BindingChanged,
    DuplicateKey { scope: String, row_index: u64 },
    BufferFull,
    RequestTooLarge,
    Draining,
    Conflict,
}

impl WriteFailure {
    /// PostgreSQL SQLSTATE for this failure.
    pub fn sqlstate(&self) -> &'static str {
        match self {
            Self::DuplicateKey { .. } => "23505",
            Self::BindingChanged | Self::Conflict => "40001",
            Self::WorkingSetTooLarge | Self::RequestTooLarge => "54000",
            Self::CommitUnknown => "XX000",
            Self::BufferFull => "53300",
            Self::FlushNotCommitted => "57014",
            Self::DrainAborted | Self::Draining => "57P01",
        }
    }

    /// Short code shared with the HTTP `error` field, except the scratch overflow which
    /// the HTTP API names `write_working_set_too_large`.
    pub fn code(&self) -> &'static str {
        match self {
            Self::CommitUnknown => "commit_unknown",
            Self::FlushNotCommitted => "flush_not_committed",
            Self::DrainAborted => "drain_aborted",
            Self::WorkingSetTooLarge => "write_working_set_too_large",
            Self::BindingChanged => "binding_changed",
            Self::DuplicateKey { .. } => "duplicate_key",
            Self::BufferFull => "buffer_full",
            Self::RequestTooLarge => "request_too_large",
            Self::Draining => "draining",
            Self::Conflict => "conflict",
        }
    }
}

/// Classify `err` the same way the managed HTTP write path does.
pub fn classify_write_failure(err: &Error) -> Option<WriteFailure> {
    if commit::is_state_unknown(err) || err.message().contains(COMMIT_STATE_UNKNOWN) {
        return Some(WriteFailure::CommitUnknown);
    }
    if let Some(failure) = classify_message(err.message()) {
        return Some(failure);
    }
    if err.kind() == ErrorKind::CatalogCommitConflicts {
        return Some(WriteFailure::Conflict);
    }
    None
}

#[cfg(any(test, feature = "pg"))]
pub fn classify_failure_text(message: &str) -> Option<WriteFailure> {
    // An uncertain commit can still say "commit conflict". That is not a retryable 409.
    if message.contains(COMMIT_STATE_UNKNOWN) || message.contains("commit_unknown") {
        return Some(WriteFailure::CommitUnknown);
    }
    classify_message(message)
}

/// Text a client sees. Uncertain commits name `commit_unknown` so a frontend that only
/// has the message does not classify them as a definite conflict.
#[cfg(any(test, feature = "datafusion-sql"))]
pub fn client_message(err: &Error) -> String {
    let text = err.to_string();
    if classify_write_failure(err) == Some(WriteFailure::CommitUnknown) && !text.contains("commit_unknown") {
        format!("commit_unknown: {text}")
    } else {
        text
    }
}

fn classify_message(message: &str) -> Option<WriteFailure> {
    if message.contains("flush_not_committed") {
        return Some(WriteFailure::FlushNotCommitted);
    }
    if message.contains("drain_aborted") {
        return Some(WriteFailure::DrainAborted);
    }
    if message.contains("working_set_too_large") {
        return Some(WriteFailure::WorkingSetTooLarge);
    }
    if message.contains("binding_changed") {
        return Some(WriteFailure::BindingChanged);
    }
    if let Some(rest) = message.split("ingest_refuse:").nth(1) {
        let mut parts = rest.split(':');
        let tag = parts.next().unwrap_or("").trim();
        return match tag {
            "duplicate_key" => {
                let scope = parts.next().unwrap_or("request").trim().to_string();
                let row_index = parts.next().unwrap_or("0").trim().parse::<u64>().unwrap_or(0);
                Some(WriteFailure::DuplicateKey { scope, row_index })
            }
            "buffer_full" => Some(WriteFailure::BufferFull),
            "request_too_large" => Some(WriteFailure::RequestTooLarge),
            "draining" => Some(WriteFailure::Draining),
            _ => None,
        };
    }
    None
}

/// SQLSTATE for an Iceberg error that is not a [`WriteFailure`].
pub fn iceberg_sqlstate(err: &Error) -> &'static str {
    if let Some(failure) = classify_write_failure(err) {
        return failure.sqlstate();
    }
    match err.kind() {
        ErrorKind::TableNotFound | ErrorKind::NamespaceNotFound => "42P01",
        ErrorKind::FeatureUnsupported => "0A000",
        ErrorKind::DataInvalid => "22023",
        ErrorKind::CatalogCommitConflicts => "40001",
        _ => "XX000",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tags_match_the_http_contract() {
        let dup = Error::new(ErrorKind::DataInvalid, "ingest_refuse:duplicate_key:request:1".to_string());
        match classify_write_failure(&dup).unwrap() {
            WriteFailure::DuplicateKey { scope, row_index } => {
                assert_eq!(scope, "request");
                assert_eq!(row_index, 1);
                assert_eq!(WriteFailure::DuplicateKey { scope, row_index }.sqlstate(), "23505");
            }
            other => panic!("{other:?}"),
        }
        let changed = Error::new(ErrorKind::DataInvalid, "binding_changed: schema changed".to_string());
        assert_eq!(classify_write_failure(&changed), Some(WriteFailure::BindingChanged));
        let large = Error::new(ErrorKind::DataInvalid, "working_set_too_large: decoded rows 9 exceed scratch 1".to_string());
        assert_eq!(classify_write_failure(&large), Some(WriteFailure::WorkingSetTooLarge));
        let conflict = Error::new(ErrorKind::CatalogCommitConflicts, "commit conflict".to_string());
        assert_eq!(classify_write_failure(&conflict), Some(WriteFailure::Conflict));
        let unknown = Error::new(ErrorKind::CatalogCommitConflicts, "commit conflict".to_string()).with_context(COMMIT_STATE_UNKNOWN, "true");
        assert_eq!(classify_write_failure(&unknown), Some(WriteFailure::CommitUnknown));
        let shown = client_message(&unknown);
        assert!(shown.contains("commit_unknown"), "{shown}");
        assert_eq!(classify_failure_text(&shown), Some(WriteFailure::CommitUnknown));
        assert_eq!(
            classify_failure_text("commit conflict: commit_state_unknown"),
            Some(WriteFailure::CommitUnknown)
        );
    }
}
