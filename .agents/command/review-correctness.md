---
description: Review current changes against the iceberg-index-ext correctness rules
---

Review the current changes (diff the working tree, or what $ARGUMENTS names) against the hard rules in `AGENTS.md` and the design in `docs/DESIGN.md` §1. Check each item and cite `file:line`:

1. Lookup results still equal a full scan: live-file intersection, delete filtering (DV, v2 position deletes, and the equality-delete fallback), and catch-up for files with `data_sequence_number > synced_seq`. No file may be served by both point-read and scan.
2. No tombstones or sequence-number resolution were introduced into the index.
3. Commits: requirements (`assert-table-uuid`, `assert-ref-snapshot-id`) are present. Before a retry, landed-snapshot detection runs. The `Idempotency-Key` is reused on retry. A 409 after an uncertain attempt is reported as `commit_state_unknown`.
4. Index tables committed together with the base (or first, when the committer is not atomic), and `synced_snapshot_id` advanced only for indexes synced to the parent snapshot.
5. DV handling: one DV per data file per snapshot, existing DV and position deletes merged, the old DV manifest entry removed.
6. Zero-fork and version pins are intact. Feature gates are correct, and `index-core` builds alone.
7. Tests exist for the new behavior, use the oracle pattern, and cover V2 and V3 when deletes are involved.

Report findings ordered by severity (bug / risk / nit). Don't edit code unless asked.
