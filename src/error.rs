//! Error helpers. The crate reuses [`iceberg::Error`] so callers deal with one error type.

use iceberg::{Error, ErrorKind};

pub(crate) fn invalid(msg: impl Into<String>) -> Error {
    Error::new(ErrorKind::DataInvalid, msg.into())
}

/// The plan cannot fit one scratch reservation. HTTP status mapping is later; this stays
/// [`ErrorKind::DataInvalid`].
pub(crate) fn working_set_too_large(detail: impl std::fmt::Display) -> Error {
    invalid(format!("working_set_too_large: {detail}"))
}

pub(crate) fn unexpected(msg: impl Into<String>) -> Error {
    Error::new(ErrorKind::Unexpected, msg.into())
}

pub(crate) fn feature(msg: impl Into<String>) -> Error {
    Error::new(ErrorKind::FeatureUnsupported, msg.into())
}

/// Convert any displayable foreign error (arrow, parquet, serde) into an iceberg error.
pub(crate) fn ext<E: std::error::Error + Send + Sync + 'static>(ctx: &str) -> impl FnOnce(E) -> Error + '_ {
    move |e| Error::new(ErrorKind::Unexpected, ctx.to_string()).with_source(e)
}

/// Lock `mutex`, mapping poison to an iceberg error.
pub(crate) fn mutex_lock<'a, T>(mutex: &'a std::sync::Mutex<T>, what: &str) -> iceberg::Result<std::sync::MutexGuard<'a, T>> {
    mutex.lock().map_err(|_| unexpected(format!("{what} mutex poisoned")))
}
