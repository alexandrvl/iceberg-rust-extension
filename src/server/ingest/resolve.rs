//! Duplicate policy for one table batch, before a request is published.
//!
//! `KeyBatch::push` inspects the whole request against a copy of the decision and mutates
//! the batch only when every row is accepted. Appends do not use this map: every incoming
//! row is kept. A null key is invalid for every merge policy. Comparison is by field id.
//! Floats treat all NaNs as equal and signed zeroes as equal. Decimal scale and timestamp
//! precision are the caller's schema scale; this module does not rescale.

#![allow(dead_code)]

use std::collections::BTreeMap;

use super::OnDuplicate;
use crate::error::invalid;

/// Primary-key value. These are the types [`crate::schema::check_indexable`] allows.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Key {
    Int(i32),
    Long(i64),
    String(String),
    Date(i32),
    Uuid([u8; 16]),
    Binary(Vec<u8>),
    /// Unscaled coefficient at the schema scale. Callers normalize before `push`.
    Decimal {
        scale: u32,
        unscaled: i128,
    },
    TimestampMicros(i64),
    TimestamptzMicros(i64),
}

/// One stored field. `Null` equals `Null`. Floats are not primary keys; they can still be compared.
#[derive(Clone, Debug)]
pub(crate) enum Scalar {
    Null,
    Bool(bool),
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    String(String),
    Binary(Vec<u8>),
    Fixed(Vec<u8>),
    Decimal { scale: u32, unscaled: i128 },
    Date(i32),
    TimeMicros(i64),
    TimestampMicros(i64),
    TimestamptzMicros(i64),
    TimestampNanos(i64),
    TimestamptzNanos(i64),
    Uuid([u8; 16]),
}

#[derive(Clone, Debug)]
pub(crate) struct Row {
    pub key: Option<Key>,
    /// `(field_id, value)`. Compared after sorting by field id.
    pub fields: Vec<(i32, Scalar)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DuplicateScope {
    Request,
    TableBatch,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DuplicateReject {
    pub scope: DuplicateScope,
    pub row_index: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RequestStats {
    pub applied: u64,
    pub superseded: u64,
}

#[derive(Clone, Debug)]
struct Stored {
    request: usize,
    fields: Vec<(i32, Scalar)>,
}

#[derive(Clone, Debug)]
struct Account {
    applied: u64,
    superseded: u64,
}

/// Accepted keys of one destination entry. Not a uniqueness check against Iceberg.
#[derive(Clone, Debug)]
pub(crate) struct KeyBatch {
    policy: OnDuplicate,
    keys: BTreeMap<Key, Stored>,
    accounts: Vec<Account>,
}

impl KeyBatch {
    pub(crate) fn new(policy: OnDuplicate) -> Self {
        Self {
            policy,
            keys: BTreeMap::new(),
            accounts: Vec::new(),
        }
    }

    pub(crate) fn has_requests(&self) -> bool {
        !self.accounts.is_empty()
    }

    pub(crate) fn last_stats(&self) -> Option<RequestStats> {
        self.accounts.last().map(|account| RequestStats {
            applied: account.applied,
            superseded: account.superseded,
        })
    }

    pub(crate) fn stats(&self, request: usize) -> Option<RequestStats> {
        self.accounts.get(request).map(|account| RequestStats {
            applied: account.applied,
            superseded: account.superseded,
        })
    }

    /// Rows that should be written for this batch, one per surviving key.
    pub(crate) fn winners(&self) -> Vec<Row> {
        self.keys
            .iter()
            .map(|(key, stored)| Row {
                key: Some(key.clone()),
                fields: stored.fields.clone(),
            })
            .collect()
    }

    /// Accept `rows` or reject the entire request. On rejection `self` is unchanged.
    pub(crate) fn push(&mut self, rows: &[Row]) -> Result<RequestStats, DuplicateReject> {
        match self.policy {
            OnDuplicate::RejectRequest => self.push_reject(rows, false),
            OnDuplicate::RejectConflictingValues => self.push_reject(rows, true),
            OnDuplicate::FirstWins => self.push_keep(rows, false),
            OnDuplicate::LastWins => self.push_keep(rows, true),
        }
    }

    fn push_reject(&mut self, rows: &[Row], coalesce_identical: bool) -> Result<RequestStats, DuplicateReject> {
        let mut local: BTreeMap<Key, Vec<(i32, Scalar)>> = BTreeMap::new();
        let mut applied = 0u64;
        for (index, row) in rows.iter().enumerate() {
            let key = required_key(row, index)?;
            let fields = normalized(&row.fields);
            if let Some(previous) = local.get(&key) {
                if !coalesce_identical || !fields_eq(previous, &fields) {
                    return Err(DuplicateReject {
                        scope: DuplicateScope::Request,
                        row_index: index as u32,
                    });
                }
                continue;
            }
            if let Some(stored) = self.keys.get(&key) {
                if !coalesce_identical || !fields_eq(&stored.fields, &fields) {
                    return Err(DuplicateReject {
                        scope: DuplicateScope::TableBatch,
                        row_index: index as u32,
                    });
                }
                continue;
            }
            local.insert(key, fields);
            applied += 1;
        }
        let request = self.accounts.len();
        for (key, fields) in local {
            self.keys.insert(key, Stored { request, fields });
        }
        let stats = RequestStats {
            applied,
            superseded: rows.len() as u64 - applied,
        };
        self.accounts.push(Account {
            applied: stats.applied,
            superseded: stats.superseded,
        });
        Ok(stats)
    }

    fn push_keep(&mut self, rows: &[Row], last_wins: bool) -> Result<RequestStats, DuplicateReject> {
        let mut local: BTreeMap<Key, (u32, Vec<(i32, Scalar)>)> = BTreeMap::new();
        for (index, row) in rows.iter().enumerate() {
            let key = required_key(row, index)?;
            let fields = normalized(&row.fields);
            if last_wins || !local.contains_key(&key) {
                local.insert(key, (index as u32, fields));
            }
        }
        let request = self.accounts.len();
        let mut applied = 0u64;
        for (key, (_ordinal, fields)) in local {
            if !last_wins && self.keys.contains_key(&key) {
                continue;
            }
            if last_wins
                && let Some(previous) = self.keys.get(&key)
                && previous.request != request
            {
                let owner = &mut self.accounts[previous.request];
                owner.applied = owner.applied.saturating_sub(1);
                owner.superseded += 1;
            }
            self.keys.insert(key, Stored { request, fields });
            applied += 1;
        }
        let stats = RequestStats {
            applied,
            superseded: rows.len() as u64 - applied,
        };
        self.accounts.push(Account {
            applied: stats.applied,
            superseded: stats.superseded,
        });
        Ok(stats)
    }
}

fn required_key(row: &Row, index: usize) -> Result<Key, DuplicateReject> {
    row.key.clone().ok_or(DuplicateReject {
        scope: DuplicateScope::Request,
        row_index: index as u32,
    })
}

pub(crate) fn reject_error(reject: DuplicateReject) -> iceberg::Error {
    let scope = match reject.scope {
        DuplicateScope::Request => "request",
        DuplicateScope::TableBatch => "table_batch",
    };
    // A missing key is not a duplicate. Callers still see it as an invalid row.
    if reject.row_index == u32::MAX {
        return invalid(format!("ingest_refuse:invalid_request:{scope}:0"));
    }
    invalid(format!("ingest_refuse:duplicate_key:{scope}:{}", reject.row_index))
}

pub(crate) fn invalid_row(row_index: u32) -> iceberg::Error {
    invalid(format!("ingest_refuse:invalid_request:request:{row_index}"))
}

fn normalized(fields: &[(i32, Scalar)]) -> Vec<(i32, Scalar)> {
    let mut fields = fields.to_vec();
    fields.sort_by_key(|(id, _)| *id);
    fields
}

fn fields_eq(left: &[(i32, Scalar)], right: &[(i32, Scalar)]) -> bool {
    left.len() == right.len() && left.iter().zip(right).all(|(lhs, rhs)| lhs.0 == rhs.0 && scalar_eq(&lhs.1, &rhs.1))
}

fn scalar_eq(left: &Scalar, right: &Scalar) -> bool {
    match (left, right) {
        (Scalar::Null, Scalar::Null) => true,
        (Scalar::Float(lhs), Scalar::Float(rhs)) => float_eq(*lhs, *rhs),
        (Scalar::Double(lhs), Scalar::Double(rhs)) => double_eq(*lhs, *rhs),
        (Scalar::Bool(lhs), Scalar::Bool(rhs)) => lhs == rhs,
        (Scalar::Int(lhs), Scalar::Int(rhs)) => lhs == rhs,
        (Scalar::Long(lhs), Scalar::Long(rhs)) => lhs == rhs,
        (Scalar::String(lhs), Scalar::String(rhs)) => lhs == rhs,
        (Scalar::Binary(lhs), Scalar::Binary(rhs)) | (Scalar::Fixed(lhs), Scalar::Fixed(rhs)) => lhs == rhs,
        (Scalar::Decimal { scale: ls, unscaled: lu }, Scalar::Decimal { scale: rs, unscaled: ru }) => ls == rs && lu == ru,
        (Scalar::Date(lhs), Scalar::Date(rhs)) => lhs == rhs,
        (Scalar::TimeMicros(lhs), Scalar::TimeMicros(rhs))
        | (Scalar::TimestampMicros(lhs), Scalar::TimestampMicros(rhs))
        | (Scalar::TimestamptzMicros(lhs), Scalar::TimestamptzMicros(rhs))
        | (Scalar::TimestampNanos(lhs), Scalar::TimestampNanos(rhs))
        | (Scalar::TimestamptzNanos(lhs), Scalar::TimestamptzNanos(rhs)) => lhs == rhs,
        (Scalar::Uuid(lhs), Scalar::Uuid(rhs)) => lhs == rhs,
        _ => false,
    }
}

fn float_eq(left: f32, right: f32) -> bool {
    (left.is_nan() && right.is_nan()) || (left == 0.0 && right == 0.0) || left.to_bits() == right.to_bits()
}

fn double_eq(left: f64, right: f64) -> bool {
    (left.is_nan() && right.is_nan()) || (left == 0.0 && right == 0.0) || left.to_bits() == right.to_bits()
}

/// Map a missing key onto the invalid-row error. `push` reports it as [`DuplicateReject`]
/// with scope request; this helper is what the ring returns.
pub(crate) fn push_error(rows: &[Row], reject: DuplicateReject) -> iceberg::Error {
    if rows.get(reject.row_index as usize).is_some_and(|row| row.key.is_none()) {
        invalid_row(reject.row_index)
    } else {
        reject_error(reject)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn long_row(id: i64, amount: &str) -> Row {
        Row {
            key: Some(Key::Long(id)),
            fields: vec![(1, Scalar::Long(id)), (2, Scalar::String(amount.into()))],
        }
    }

    fn ids(batch: &KeyBatch) -> Vec<i64> {
        batch
            .winners()
            .into_iter()
            .map(|row| match row.key.unwrap() {
                Key::Long(value) => value,
                other => panic!("unexpected {other:?}"),
            })
            .collect()
    }

    fn amounts(batch: &KeyBatch) -> Vec<String> {
        batch
            .winners()
            .into_iter()
            .map(|row| match &row.fields.iter().find(|(id, _)| *id == 2).unwrap().1 {
                Scalar::String(value) => value.clone(),
                other => panic!("unexpected {other:?}"),
            })
            .collect()
    }

    #[test]
    fn policies_match_the_two_request_oracle() {
        let a = [long_row(7, "a"), long_row(8, "x")];
        let b = [long_row(7, "b"), long_row(9, "y")];
        for (policy, expect_ids, expect_amounts, expect_stats) in [
            (
                OnDuplicate::FirstWins,
                vec![7, 8, 9],
                vec!["a", "x", "y"],
                [RequestStats { applied: 2, superseded: 0 }, RequestStats { applied: 1, superseded: 1 }],
            ),
            (
                OnDuplicate::LastWins,
                vec![7, 8, 9],
                vec!["b", "x", "y"],
                [RequestStats { applied: 1, superseded: 1 }, RequestStats { applied: 2, superseded: 0 }],
            ),
        ] {
            let mut batch = KeyBatch::new(policy);
            assert_eq!(batch.push(&a).unwrap(), RequestStats { applied: 2, superseded: 0 });
            assert_eq!(batch.push(&b).unwrap(), expect_stats[1]);
            assert_eq!(ids(&batch), expect_ids);
            assert_eq!(amounts(&batch), expect_amounts);
            assert_eq!(batch.stats(0).unwrap(), expect_stats[0]);
            assert_eq!(batch.stats(1).unwrap(), expect_stats[1]);
        }

        let mut strict = KeyBatch::new(OnDuplicate::RejectRequest);
        strict.push(&a).unwrap();
        let err = strict.push(&b).unwrap_err();
        assert_eq!(err.scope, DuplicateScope::TableBatch);
        assert_eq!(err.row_index, 0, "7 is the first conflicting row of B");
        assert_eq!(ids(&strict), vec![7, 8], "a rejected request installs nothing");

        let mut tolerant = KeyBatch::new(OnDuplicate::RejectConflictingValues);
        let p = tolerant.push(&[long_row(7, "230")]).unwrap();
        assert_eq!(p, RequestStats { applied: 1, superseded: 0 });
        let q = tolerant.push(&[long_row(8, "220"), long_row(7, "230")]).unwrap();
        assert_eq!(q, RequestStats { applied: 1, superseded: 1 });
        let err = tolerant.push(&[long_row(9, "240"), long_row(7, "231")]).unwrap_err();
        assert_eq!(err.scope, DuplicateScope::TableBatch);
        assert_eq!(err.row_index, 1);
        assert_eq!(ids(&tolerant), vec![7, 8]);
        let follower = tolerant.push(&[long_row(7, "230")]).unwrap();
        assert_eq!(follower, RequestStats { applied: 0, superseded: 1 });
    }

    #[test]
    fn in_request_checks_run_before_the_batch() {
        let mut strict = KeyBatch::new(OnDuplicate::RejectRequest);
        let err = strict.push(&[long_row(7, "a"), long_row(7, "a"), long_row(7, "b")]).unwrap_err();
        assert_eq!(
            err,
            DuplicateReject {
                scope: DuplicateScope::Request,
                row_index: 1
            }
        );
        assert!(!strict.has_requests());

        let mut tolerant = KeyBatch::new(OnDuplicate::RejectConflictingValues);
        let err = tolerant.push(&[long_row(7, "a"), long_row(7, "a"), long_row(7, "b")]).unwrap_err();
        assert_eq!(
            err,
            DuplicateReject {
                scope: DuplicateScope::Request,
                row_index: 2
            }
        );
        assert!(!tolerant.has_requests());

        for policy in [
            OnDuplicate::RejectRequest,
            OnDuplicate::RejectConflictingValues,
            OnDuplicate::FirstWins,
            OnDuplicate::LastWins,
        ] {
            let mut batch = KeyBatch::new(policy);
            batch.push(&[long_row(8, "keep")]).unwrap();
            let err = batch
                .push(&[Row {
                    key: None,
                    fields: vec![(2, Scalar::String("x".into()))],
                }])
                .unwrap_err();
            assert_eq!(err.scope, DuplicateScope::Request);
            assert_eq!(err.row_index, 0);
            assert_eq!(amounts(&batch), vec!["keep".to_string()]);
        }
    }

    #[test]
    fn full_row_equality_covers_null_nan_and_signed_zero() {
        let mut batch = KeyBatch::new(OnDuplicate::RejectConflictingValues);
        batch
            .push(&[Row {
                key: Some(Key::Long(1)),
                fields: vec![(1, Scalar::Long(1)), (4, Scalar::Null), (5, Scalar::Float(f32::NAN)), (6, Scalar::Float(-0.0))],
            }])
            .unwrap();
        let same = batch.push(&[Row {
            key: Some(Key::Long(1)),
            fields: vec![(6, Scalar::Float(0.0)), (5, Scalar::Float(f32::NAN)), (4, Scalar::Null), (1, Scalar::Long(1))],
        }]);
        assert_eq!(same.unwrap(), RequestStats { applied: 0, superseded: 1 });
        let err = batch
            .push(&[Row {
                key: Some(Key::Long(1)),
                fields: vec![(1, Scalar::Long(1)), (4, Scalar::Long(1))],
            }])
            .unwrap_err();
        assert_eq!(err.scope, DuplicateScope::TableBatch);
        let same = Row {
            key: Some(Key::Int(1)),
            fields: vec![
                (1, Scalar::Bool(true)),
                (2, Scalar::Int(1)),
                (3, Scalar::Double(0.0)),
                (4, Scalar::Binary(vec![1])),
                (5, Scalar::Decimal { scale: 1, unscaled: 10 }),
                (6, Scalar::Date(1)),
                (7, Scalar::TimestampMicros(1)),
                (8, Scalar::TimestamptzMicros(1)),
                (9, Scalar::Uuid([1; 16])),
            ],
        };
        let mut typed = KeyBatch::new(OnDuplicate::RejectConflictingValues);
        typed.push(std::slice::from_ref(&same)).unwrap();
        assert_eq!(typed.push(&[same]).unwrap(), RequestStats { applied: 0, superseded: 1 });
    }

    #[test]
    fn every_indexable_key_type_rejects_its_own_duplicate() {
        let samples = [
            Key::Int(7),
            Key::Long(7),
            Key::String("7".into()),
            Key::Date(7),
            Key::Uuid([7; 16]),
            Key::Binary(vec![7, 8]),
            Key::Decimal { scale: 2, unscaled: 700 },
            Key::TimestampMicros(7),
            Key::TimestamptzMicros(7),
        ];
        for key in samples {
            let mut batch = KeyBatch::new(OnDuplicate::RejectRequest);
            let row = Row {
                key: Some(key.clone()),
                fields: vec![(1, Scalar::String("v".into()))],
            };
            batch.push(std::slice::from_ref(&row)).unwrap();
            let err = batch.push(&[row]).unwrap_err();
            assert_eq!(err.scope, DuplicateScope::TableBatch, "{key:?}");
            assert_eq!(batch.winners().len(), 1, "{key:?}");
            let other = match &key {
                Key::Int(_) => Key::Int(8),
                Key::Long(_) => Key::Long(8),
                Key::String(_) => Key::String("8".into()),
                Key::Date(_) => Key::Date(8),
                Key::Uuid(_) => Key::Uuid([8; 16]),
                Key::Binary(_) => Key::Binary(vec![8]),
                Key::Decimal { scale, .. } => Key::Decimal { scale: *scale, unscaled: 800 },
                Key::TimestampMicros(_) => Key::TimestampMicros(8),
                Key::TimestamptzMicros(_) => Key::TimestamptzMicros(8),
            };
            batch
                .push(&[Row {
                    key: Some(other),
                    fields: vec![(1, Scalar::String("w".into()))],
                }])
                .unwrap();
            assert_eq!(batch.winners().len(), 2, "{key:?}");
        }
    }
}
