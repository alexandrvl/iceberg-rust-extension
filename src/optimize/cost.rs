//! In-flight index cost vs a scan, from file plan + column bounds. No extra table.

use std::cmp::Ordering;
use std::collections::HashMap;

use futures::{StreamExt, TryStreamExt};
use iceberg::Result;
use iceberg::scan::FileScanTask;
use iceberg::spec::{Datum, ManifestContentType, ManifestFile, PrimitiveLiteral};
use iceberg::table::Table;

use crate::manager::DEFAULT_BUCKETS;
use crate::query::{DEFAULT_ROUTE_MARGIN_BYTES, UNION_MAX_POINTERS};

use super::TableHealth;

/// One live data file's size, row count, and bounds of the candidate key column.
#[derive(Debug, Clone)]
pub struct FileCost {
    pub bytes: u64,
    pub records: u64,
    pub lower: Option<Datum>,
    pub upper: Option<Datum>,
}

/// Gates for [`estimate_index`].
#[derive(Debug, Clone)]
pub struct IndexCostPolicy {
    pub max_selectivity: f64,
    pub margin_bytes: i64,
    pub buckets: u32,
}

impl Default for IndexCostPolicy {
    fn default() -> Self {
        Self {
            max_selectivity: 0.10,
            margin_bytes: DEFAULT_ROUTE_MARGIN_BYTES,
            buckets: DEFAULT_BUCKETS,
        }
    }
}

/// Footer/bounds estimate of an equality lookup vs a scan of overlapping files.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexCostEstimate {
    pub recommend: bool,
    pub scan_bytes: u64,
    pub index_bytes: u64,
    pub selectivity: f64,
    pub overlapping_files: usize,
    pub reason: &'static str,
}

/// Whether a file's min/max admits any of `keys`. Missing or incomparable bounds keep the file.
fn may_contain(lower: &Option<Datum>, upper: &Option<Datum>, keys: &[Datum]) -> bool {
    keys.iter().any(|k| {
        let above = lower.as_ref().is_none_or(|lo| !matches!(k.partial_cmp(lo), Some(Ordering::Less)));
        let below = upper.as_ref().is_none_or(|hi| !matches!(k.partial_cmp(hi), Some(Ordering::Greater)));
        above && below
    })
}

fn avg_key_bytes(keys: &[Datum]) -> u64 {
    match keys.first().map(|d| d.literal()) {
        Some(PrimitiveLiteral::String(_)) | Some(PrimitiveLiteral::Binary(_)) => 32,
        _ => 8,
    }
}

/// Estimate whether an equality index on `keys` would beat a scan of `files`.
pub fn estimate_index(health: &TableHealth, files: &[FileCost], keys: &[Datum], policy: &IndexCostPolicy) -> IndexCostEstimate {
    if keys.is_empty() {
        return IndexCostEstimate {
            recommend: false,
            scan_bytes: 0,
            index_bytes: 0,
            selectivity: 0.0,
            overlapping_files: 0,
            reason: "no keys",
        };
    }
    if keys.len() > UNION_MAX_POINTERS {
        return IndexCostEstimate {
            recommend: false,
            scan_bytes: 0,
            index_bytes: 0,
            selectivity: 0.0,
            overlapping_files: 0,
            reason: "too many keys",
        };
    }
    if health.dominant_share_high() && !health.dominant_has_offset_index {
        return IndexCostEstimate {
            recommend: false,
            scan_bytes: health.total_bytes,
            index_bytes: 0,
            selectivity: 0.0,
            overlapping_files: 0,
            reason: "layout_scan",
        };
    }
    let live_rows = health.live_rows.max(1);
    let selectivity = keys.len() as f64 / live_rows as f64;
    if selectivity >= policy.max_selectivity {
        return IndexCostEstimate {
            recommend: false,
            scan_bytes: 0,
            index_bytes: 0,
            selectivity,
            overlapping_files: 0,
            reason: "low_selectivity",
        };
    }
    let overlapping: Vec<&FileCost> = files.iter().filter(|f| may_contain(&f.lower, &f.upper, keys)).collect();
    let scan_bytes: u64 = overlapping.iter().map(|f| f.bytes).sum();
    let buckets = policy.buckets.max(1) as u64;
    let index_table_bytes = live_rows.saturating_mul(avg_key_bytes(keys).saturating_add(24));
    let per_bucket = index_table_bytes / buckets;
    let pages: u64 = overlapping
        .iter()
        .map(|f| {
            let per_row = f.bytes / f.records.max(1);
            (per_row.saturating_mul(keys.len() as u64).saturating_add(8192)).min(f.bytes)
        })
        .sum();
    let index_bytes = per_bucket.saturating_add(pages.max(1));
    let margin = policy.margin_bytes.max(0) as u64;
    let recommend = index_bytes.saturating_add(margin) < scan_bytes;
    IndexCostEstimate {
        recommend,
        scan_bytes,
        index_bytes,
        selectivity,
        overlapping_files: overlapping.len(),
        reason: if recommend { "beats_scan" } else { "index_not_cheaper" },
    }
}

/// True when [`estimate_index`] recommends creating the index.
pub fn recommend_index(health: &TableHealth, files: &[FileCost], keys: &[Datum], policy: &IndexCostPolicy) -> bool {
    estimate_index(health, files, keys, policy).recommend
}

/// Live data files and the named column's min/max from data manifests.
///
/// # Errors
///
/// Returns an error when the snapshot file plan or manifests cannot be read.
pub async fn collect_file_costs(table: &Table, field_id: i32) -> Result<Vec<FileCost>> {
    let Some(current) = table.metadata().current_snapshot().cloned() else {
        return Ok(Vec::new());
    };
    let tasks: Vec<FileScanTask> = table
        .scan()
        .snapshot_id(current.snapshot_id())
        .build()?
        .plan_files()
        .await?
        .try_collect()
        .await?;
    let mut by_path: HashMap<String, FileCost> = HashMap::new();
    for t in &tasks {
        let path = t.data_file_path().to_string();
        by_path.entry(path).or_insert_with(|| FileCost {
            bytes: t.file_size_in_bytes(),
            records: t.record_count().unwrap_or(0),
            lower: None,
            upper: None,
        });
    }
    let list = table.manifest_list_reader(&current).load().await?;
    let data: Vec<ManifestFile> = list
        .consume_entries()
        .into_iter()
        .filter(|m: &ManifestFile| m.content == ManifestContentType::Data)
        .collect();
    let mut manifests = futures::stream::iter(data)
        .map(|mf| {
            let reader = table.manifest_reader();
            async move { reader.read(&mf).await }
        })
        .buffer_unordered(16);
    while let Some(m) = manifests.try_next().await? {
        for e in m.entries().iter().filter(|e| e.is_alive()) {
            let f = e.data_file();
            if let Some(cost) = by_path.get_mut(f.file_path()) {
                cost.lower = f.lower_bounds().get(&field_id).cloned();
                cost.upper = f.upper_bounds().get(&field_id).cloned();
            }
        }
    }
    Ok(by_path.into_values().collect())
}

#[cfg(test)]
mod tests {
    use iceberg::spec::Datum;

    use super::*;
    use crate::optimize::TableHealth;

    fn health(live_rows: u64, total: u64, dominant: u64, offset: bool) -> TableHealth {
        TableHealth {
            snapshot_id: Some(1),
            data_files: 4,
            total_bytes: total,
            dominant_bytes: dominant,
            dominant_path: Some("f.parquet".into()),
            dominant_has_offset_index: offset,
            live_rows,
            ..TableHealth::default()
        }
    }

    fn files(n: usize, bytes: u64, records: u64) -> Vec<FileCost> {
        (0..n)
            .map(|i| FileCost {
                bytes,
                records,
                lower: Some(Datum::long(i as i64 * 1000)),
                upper: Some(Datum::long(i as i64 * 1000 + 999)),
            })
            .collect()
    }

    #[test]
    fn cost_estimate_skips_layout_scan() {
        let h = health(10_000, 100, 95, false);
        let f = files(1, 95, 10_000);
        let est = estimate_index(&h, &f, &[Datum::long(1)], &IndexCostPolicy::default());
        assert!(!est.recommend, "{est:?}");
        assert_eq!(est.reason, "layout_scan");
    }

    #[test]
    fn cost_estimate_skips_low_selectivity() {
        let h = health(100, 40, 10, true);
        let f = files(4, 10, 25);
        let keys: Vec<Datum> = (0..20).map(Datum::long).collect();
        let est = estimate_index(&h, &f, &keys, &IndexCostPolicy::default());
        assert!(!est.recommend, "{est:?}");
        assert_eq!(est.reason, "low_selectivity");
        assert!(est.selectivity > 0.10);
    }

    #[test]
    fn cost_estimate_beats_overlapping_bounds() {
        let h = health(20_000, 40 << 20, 10 << 20, true);
        let f = files(4, 10 << 20, 5_000);
        let est = estimate_index(&h, &f, &[Datum::long(50)], &IndexCostPolicy::default());
        assert!(est.recommend, "{est:?}");
        assert_eq!(est.overlapping_files, 1);
        let margin = IndexCostPolicy::default().margin_bytes as u64;
        assert!(est.index_bytes + margin < est.scan_bytes);
    }
}
