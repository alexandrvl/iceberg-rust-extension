//! Per-statement write samples for the Postgres writer.
//!
//! The SQL and `COPY` insert paths fill [`WRITE_REPORT`] when a commit runs.
//! Buffered transaction statements leave it empty; `COMMIT` records one sample.

use std::sync::{Arc, Mutex};
use std::time::Instant;

use iceberg::Error;

use crate::commit;
use crate::error::mutex_lock;
use crate::metrics::{FlightRing, WriteSample};
use crate::mutate::WriteOutcome;

tokio::task_local! {
    /// Set for one Postgres write statement so the mutator path can stash its outcome.
    pub static WRITE_REPORT: Arc<Mutex<WriteReport>>;
}

/// Outcome of one committed write, or the error that stopped it.
#[derive(Default)]
pub(crate) struct WriteReport {
    pub table: Option<String>,
    pub outcome: Option<WriteOutcome>,
    pub error: Option<Error>,
}

impl WriteReport {
    pub(crate) fn new() -> Arc<Mutex<Self>> {
        Arc::new(Mutex::new(Self::default()))
    }
}

/// Remember a successful commit for the current statement.
pub(crate) fn note_committed_write(table: &str, outcome: &WriteOutcome) {
    let _ = WRITE_REPORT.try_with(|report| {
        if let Ok(mut slot) = mutex_lock(report, "write report") {
            slot.table = Some(table.to_string());
            slot.outcome = Some(outcome.clone());
            slot.error = None;
        }
    });
}

/// Remember a failed commit for the current statement.
pub(crate) fn note_failed_write(table: &str, error: &Error) {
    let _ = WRITE_REPORT.try_with(|report| {
        if let Ok(mut slot) = mutex_lock(report, "write report") {
            slot.table = Some(table.to_string());
            slot.outcome = None;
            slot.error = Some(Error::new(error.kind(), error.to_string()));
        }
    });
}

/// Record the current statement on `ring` when a commit ran or failed.
pub(crate) fn record_write_report(ring: &FlightRing, started: Instant, report: &WriteReport) {
    let Some(table) = report.table.as_deref() else {
        return;
    };
    let duration_ms = started.elapsed().as_secs_f64() * 1000.0;
    let sample = if let Some(outcome) = &report.outcome {
        let lock_wait_ms = outcome.lock_wait_us as f64 / 1000.0;
        let mutate_ms = if outcome.mutate_us > 0 {
            outcome.mutate_us as f64 / 1000.0
        } else {
            (duration_ms - lock_wait_ms).max(0.0)
        };
        WriteSample {
            conflict: false,
            error: false,
            duration_ms,
            prepare_ms: (duration_ms - lock_wait_ms - mutate_ms).max(0.0),
            lock_wait_ms,
            mutate_ms,
            index_entries: outcome.index_entries,
            attempts: outcome.attempts,
            rows: outcome.rows,
        }
    } else if let Some(error) = &report.error {
        let conflict = commit::is_conflict(error);
        WriteSample {
            conflict,
            error: !conflict,
            duration_ms,
            prepare_ms: duration_ms,
            lock_wait_ms: 0.0,
            mutate_ms: 0.0,
            index_entries: 0,
            attempts: 0,
            rows: 0,
        }
    } else {
        return;
    };
    let _ = ring.record_write(table, sample);
}

/// Record a `COMMIT` of a session buffer. Empty plans do not record.
pub(crate) fn record_commit(ring: &FlightRing, table: &str, started: Instant, result: &iceberg::Result<WriteOutcome>) {
    let mut report = WriteReport {
        table: Some(table.to_string()),
        outcome: None,
        error: None,
    };
    match result {
        Ok(outcome) if outcome.snapshot_id.is_some() || outcome.rows > 0 => report.outcome = Some(outcome.clone()),
        Ok(_) => return,
        Err(err) => report.error = Some(Error::new(err.kind(), err.to_string())),
    }
    record_write_report(ring, started, &report);
}
