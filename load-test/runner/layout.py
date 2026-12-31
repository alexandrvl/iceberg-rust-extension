"""Dump Iceberg physical layout through Trino after a write soak."""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from typing import Any

import trino

from config import load_spec, soak_settings
from verifier import qualified_table


def _connect(config: dict[str, Any]):
    return trino.dbapi.connect(
        host=config["trino_host"],
        port=config["trino_port"],
        user=config["trino_user"],
        catalog=config["trino_catalog"],
        schema=config["table_ns"],
    )


def _fetch(cur, sql: str) -> list[dict[str, Any]]:
    cur.execute(sql)
    cols = [d[0] for d in cur.description]
    rows = []
    for raw in cur.fetchall():
        item = {}
        for key, value in zip(cols, raw):
            iso = getattr(value, "isoformat", None)
            if callable(iso):
                item[key] = iso()
            elif isinstance(value, (bytes, bytearray)):
                item[key] = value.hex()
            else:
                item[key] = value
        rows.append(item)
    return rows


def _table_layout(cur, catalog: str, schema: str, table: str) -> dict[str, Any]:
    ident = qualified_table(catalog, schema, table)
    files = _fetch(cur, f'SELECT * FROM {catalog}.{schema}."{table}$files"')
    snapshots = _fetch(cur, f'SELECT * FROM {catalog}.{schema}."{table}$snapshots"')
    manifests = _fetch(cur, f'SELECT * FROM {catalog}.{schema}."{table}$manifests"')
    partitions = _fetch(cur, f'SELECT * FROM {catalog}.{schema}."{table}$partitions"')
    data_files = [f for f in files if int(f.get("content") or 0) == 0]
    delete_files = [f for f in files if int(f.get("content") or 0) != 0]
    sizes = [int(f.get("file_size_in_bytes") or 0) for f in data_files]
    rows = [int(f.get("record_count") or 0) for f in data_files]
    return {
        "table": ident,
        "snapshot_count": len(snapshots),
        "manifest_count": len(manifests),
        "partition_count": len(partitions),
        "data_file_count": len(data_files),
        "delete_file_count": len(delete_files),
        "data_file_bytes": sum(sizes),
        "data_file_rows": sum(rows),
        "mean_data_file_bytes": (sum(sizes) / len(sizes)) if sizes else 0,
        "snapshots": snapshots[-5:],
        "partitions": partitions,
        "files": files,
        "manifests": manifests,
    }


def dump_layout() -> dict[str, Any]:
    spec = load_spec()
    config = soak_settings(spec)
    catalog = config["trino_catalog"]
    schema = config["table_ns"]
    table = config["table_name"]
    conn = _connect(config)
    cur = conn.cursor()
    try:
        layout = {
            "dumped_at": datetime.now(timezone.utc).isoformat(),
            "config_id": config.get("config_id"),
            "post_write": True,
            "base": _table_layout(cur, catalog, schema, table),
            "indexes": {},
        }
        for idx in config.get("indexes") or []:
            name = idx.get("name")
            if not name:
                continue
            idx_table = f"{table}__idx_{name}"
            try:
                layout["indexes"][name] = _table_layout(cur, catalog, schema, idx_table)
            except Exception as exc:
                layout["indexes"][name] = {"error": str(exc), "table": idx_table}
        try:
            layout["table_properties"] = _fetch(
                cur,
                f"SELECT * FROM {catalog}.{schema}.\"{table}$properties\"",
            )
        except Exception as exc:
            layout["table_properties"] = {"error": str(exc)}
    finally:
        cur.close()
        conn.close()
    return layout


def main() -> None:
    reports_dir = os.environ.get("REPORTS_DIR", "/reports")
    os.makedirs(reports_dir, exist_ok=True)
    layout = dump_layout()
    path = os.path.join(reports_dir, "layout.json")
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(layout, fh, indent=2, default=str)
    base = layout["base"]
    print(
        f"Layout {layout.get('config_id')}: data_files={base['data_file_count']} "
        f"delete_files={base['delete_file_count']} manifests={base['manifest_count']} "
        f"snapshots={base['snapshot_count']} bytes={base['data_file_bytes']}"
    )
    print(f"Wrote {path}")


if __name__ == "__main__":
    main()
