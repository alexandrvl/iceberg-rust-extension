//! Index `file_path` values stored relative to the base table location.
//!
//! Base manifests keep fully qualified URIs. Only the index column is rewritten.
//! Scheme and authority are split with a scanner so `%2F` and `+` stay intact
//! (`url::Url` would decode them). `s3` and `s3a` are different schemes.

/// `path` stored as a relative child of `base`, or unchanged when it is not a strict child
/// or when the relative suffix would look like a URI or an absolute path.
pub(crate) fn to_relative_pointer_path(base: &str, path: &str) -> String {
    let Some(rel) = child_suffix(base, path) else {
        return path.to_string();
    };
    if rel.starts_with('/') || split_uri(&rel).is_some() {
        return path.to_string();
    }
    rel
}

/// Absolute stored values (valid `scheme://...` or a leading `/`) are returned unchanged so
/// an index written before this change still opens. A relative value is joined onto `base`.
pub(crate) fn resolve_pointer_path(base: &str, stored: &str) -> String {
    if split_uri(stored).is_some() || stored.starts_with('/') {
        return stored.to_string();
    }
    let base = base.trim_end_matches('/');
    if stored.is_empty() {
        return base.to_string();
    }
    format!("{base}/{stored}")
}

/// Suffix of `path` after `base` when `path` is a strict child. No leading slash.
fn child_suffix(base: &str, path: &str) -> Option<String> {
    match (split_uri(base), split_uri(path)) {
        (Some(b), Some(p)) => {
            if b.scheme != p.scheme || b.authority != p.authority {
                return None;
            }
            suffix(b.path, p.path)
        }
        (None, None) => suffix(base, path),
        _ => None,
    }
}

pub(crate) struct Parts<'a> {
    pub(crate) scheme: &'a str,
    pub(crate) authority: &'a str,
    pub(crate) path: &'a str,
}

/// `scheme://authority/path`. `path` includes the leading `/` when one was present.
pub(crate) fn split_uri(s: &str) -> Option<Parts<'_>> {
    let idx = s.find("://")?;
    let scheme = &s[..idx];
    if scheme.is_empty() || !scheme.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'+' || b == b'.' || b == b'-') {
        return None;
    }
    let rest = &s[idx + 3..];
    let (authority, path) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, ""),
    };
    Some(Parts { scheme, authority, path })
}

fn suffix(base: &str, path: &str) -> Option<String> {
    let base = base.trim_end_matches('/');
    if base.is_empty() {
        return None;
    }
    let rest = path.strip_prefix(base)?;
    let rest = rest.strip_prefix('/')?;
    if rest.is_empty() {
        return None;
    }
    Some(rest.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn child_of_the_table_location_is_relative() {
        let base = "s3://bucket/warehouse/ns";
        let path = "s3://bucket/warehouse/ns/data/f.parquet";
        assert_eq!(to_relative_pointer_path(base, path), "data/f.parquet");
        assert_eq!(resolve_pointer_path(base, "data/f.parquet"), format!("{base}/data/f.parquet"));
    }

    #[test]
    fn other_bucket_and_scheme_stay_absolute() {
        let base = "s3://bucket/warehouse/ns";
        let other = "s3://other/warehouse/ns/data/f.parquet";
        assert_eq!(to_relative_pointer_path(base, other), other);
        let s3a = "s3a://bucket/warehouse/ns/data/f.parquet";
        assert_eq!(to_relative_pointer_path(base, s3a), s3a);
    }

    #[test]
    fn encoded_characters_are_not_decoded() {
        let base = "s3://bucket/a+b";
        let path = "s3://bucket/a+b/x%2Fy.parquet";
        assert_eq!(to_relative_pointer_path(base, path), "x%2Fy.parquet");
        assert_eq!(resolve_pointer_path(base, "x%2Fy.parquet"), "s3://bucket/a+b/x%2Fy.parquet");
    }

    #[test]
    fn absolute_stored_values_resolve_unchanged() {
        assert_eq!(resolve_pointer_path("s3://b/t", "s3://b/t/old.parquet"), "s3://b/t/old.parquet");
        assert_eq!(resolve_pointer_path("file:///tmp/t", "/tmp/t/old.parquet"), "/tmp/t/old.parquet");
    }

    #[test]
    fn scheme_less_prefix_matches_only_when_both_lack_a_scheme() {
        assert_eq!(to_relative_pointer_path("/tmp/t", "/tmp/t/data/f.parquet"), "data/f.parquet");
        assert_eq!(
            to_relative_pointer_path("/tmp/t", "file:///tmp/t/data/f.parquet"),
            "file:///tmp/t/data/f.parquet"
        );
    }

    #[test]
    fn uri_like_partition_values_and_double_slashes_roundtrip() {
        let base = "s3://bucket/warehouse/t";
        let with_scheme_in_partition = "s3://bucket/warehouse/t/url=http://example.com/part.parquet";
        let rel = to_relative_pointer_path(base, with_scheme_in_partition);
        assert_eq!(rel, "url=http://example.com/part.parquet");
        assert_eq!(resolve_pointer_path(base, &rel), with_scheme_in_partition);

        let double_slash = "s3://bucket/warehouse/t//data/part.parquet";
        let kept = to_relative_pointer_path(base, double_slash);
        assert_eq!(kept, double_slash);
        assert_eq!(resolve_pointer_path(base, &kept), double_slash);

        let ambiguous_scheme_dir = "s3://bucket/warehouse/t/http://dir/part.parquet";
        let kept2 = to_relative_pointer_path(base, ambiguous_scheme_dir);
        assert_eq!(kept2, ambiguous_scheme_dir);
        assert_eq!(resolve_pointer_path(base, &kept2), ambiguous_scheme_dir);
    }
}
