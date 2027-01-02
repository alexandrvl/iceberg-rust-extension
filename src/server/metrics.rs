//! Re-export. [`FlightRing`] lives in [`crate::metrics`] so Postgres can record samples.

pub(crate) use crate::metrics::*;
