# Changelog

## 0.1.0

Initial unpublished crate.

- Secondary indexes stored as separate Iceberg tables, with lookups that match a full scan.
- Merge-on-read deletes and updates that keep indexes in the same commit.
- Optional DataFusion SQL, REST multi-table commit, HTTP server, and Postgres wire frontend.
