"""YAML soak spec plus env overrides."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import yaml

ICEBERG_PRIMITIVES = {
    "boolean",
    "int",
    "long",
    "float",
    "double",
    "date",
    "time",
    "timestamp",
    "timestamptz",
    "timestamp_ns",
    "timestamptz_ns",
    "string",
    "uuid",
    "binary",
}

# Transforms accepted in table.partition (Iceberg REST partition-spec field transforms).
PARTITION_TRANSFORMS = {
    "identity",
    "year",
    "month",
    "day",
    "hour",
    "void",
}

INDEX_STRATEGIES = {"global", "aligned"}


def env_flag(name: str, default: str = "0") -> bool:
    return os.environ.get(name, default).strip().lower() in ("1", "true", "yes")


def env_or(name: str, default: str) -> str:
    value = os.environ.get(name)
    return default if value is None or value == "" else value


def parse_duration(d_str: str) -> float:
    d_str = d_str.strip().lower()
    if d_str.endswith("h"):
        return float(d_str[:-1]) * 3600.0
    if d_str.endswith("m"):
        return float(d_str[:-1]) * 60.0
    if d_str.endswith("s"):
        return float(d_str[:-1])
    return float(d_str)


def _default_config_path() -> Path:
    env = os.environ.get("LOADTEST_CONFIG")
    if env:
        return Path(env)
    here = Path(__file__).resolve().parent
    candidates = [
        Path("/app/loadtest.yaml"),
        here.parent / "config" / "loadtest.yaml",
        here / "loadtest.yaml",
    ]
    for path in candidates:
        if path.is_file():
            return path
    return candidates[0]


def load_spec(path: Path | None = None) -> dict[str, Any]:
    path = path or _default_config_path()
    with path.open() as fh:
        spec = yaml.safe_load(fh) or {}
    if not isinstance(spec, dict):
        raise ValueError(f"{path} must be a YAML mapping")
    spec["_path"] = str(path)
    _validate(spec, path)
    return spec


def _validate(spec: dict[str, Any], path: Path) -> None:
    table = spec.get("table") or {}
    if not table.get("namespace") or not table.get("name"):
        raise ValueError(f"{path}: table.namespace and table.name are required")
    schema = table.get("schema") or []
    if not schema:
        raise ValueError(f"{path}: table.schema must list at least one column")
    names: set[str] = set()
    for i, col in enumerate(schema):
        name = col.get("name")
        typ = col.get("type")
        if not name or not typ:
            raise ValueError(f"{path}: table.schema[{i}] needs name and type")
        if typ not in ICEBERG_PRIMITIVES:
            raise ValueError(f"{path}: unknown Iceberg type {typ!r} on {name}")
        if name in names:
            raise ValueError(f"{path}: duplicate column {name}")
        names.add(name)
    for i, part in enumerate(table.get("partition") or []):
        pname = part.get("name")
        source = part.get("source")
        transform = str(part.get("transform") or "").strip().lower()
        if not pname or not source or not transform:
            raise ValueError(f"{path}: table.partition[{i}] needs name, source, and transform")
        if source not in names:
            raise ValueError(f"{path}: table.partition[{i}] source {source!r} is not in the schema")
        # bucket[N] / truncate[N] are allowed; named transforms must be in the set.
        if transform not in PARTITION_TRANSFORMS and not (
            transform.startswith("bucket[") or transform.startswith("truncate[")
        ):
            raise ValueError(f"{path}: table.partition[{i}] unknown transform {transform!r}")
    props = table.get("properties")
    if props is not None and not isinstance(props, dict):
        raise ValueError(f"{path}: table.properties must be a mapping")
    for i, idx in enumerate(spec.get("indexes") or []):
        if not idx.get("name") or not idx.get("column"):
            raise ValueError(f"{path}: indexes[{i}] needs name and column")
        if idx["column"] not in names:
            raise ValueError(f"{path}: index {idx['name']} column {idx['column']} is not in the schema")
        for inc in idx.get("included") or []:
            if inc not in names:
                raise ValueError(f"{path}: index {idx['name']} INCLUDE {inc} is not in the schema")
        strategy = idx.get("strategy")
        if strategy is not None and str(strategy).strip().lower() not in INDEX_STRATEGIES:
            raise ValueError(f"{path}: indexes[{i}] strategy must be global or aligned")
        if str(strategy or "").strip().lower() == "aligned" and not (table.get("partition") or []):
            raise ValueError(f"{path}: indexes[{i}] strategy=aligned requires table.partition")


def soak_settings(spec: dict[str, Any]) -> dict[str, Any]:
    soak = spec.get("soak") or {}
    table = spec["table"]
    duration_str = env_or("LOAD_TEST_DURATION", str(soak.get("duration", "3h")))
    return {
        "config_path": spec.get("_path"),
        "rest_url": env_or("REST_SERVER_URL", "http://iceberg-rest-server:8080"),
        "trino_host": env_or("TRINO_HOST", "trino"),
        "trino_port": int(env_or("TRINO_PORT", "8080")),
        "trino_user": env_or("TRINO_USER", "loadtest"),
        "trino_catalog": env_or("TRINO_CATALOG", "iceberg"),
        "table_ns": env_or("TRINO_SCHEMA", str(table["namespace"])),
        "table_name": env_or("TABLE_NAME", str(table["name"])),
        "format_version": int(table.get("format_version", 3)),
        "write_token": env_or("WRITE_TOKEN", "write-token-loadtest-222"),
        "read_token": env_or("READ_TOKEN", "read-token-loadtest-111"),
        "admin_token": env_or("ADMIN_TOKEN", "admin-token-loadtest-999"),
        "duration_str": duration_str,
        "duration_sec": parse_duration(duration_str),
        "simulated_customers": int(env_or("SIMULATED_CUSTOMERS", str(soak.get("customers", 1_000_000)))),
        "concurrency": int(env_or("CONCURRENCY", str(soak.get("concurrency", 8)))),
        "min_batch_size": int(env_or("MIN_BATCH_SIZE", str(soak.get("min_batch_size", 4000)))),
        "max_batch_size": int(env_or("MAX_BATCH_SIZE", str(soak.get("max_batch_size", 8000)))),
        "duplicate_rate": float(env_or("DUPLICATE_RATE", str(soak.get("duplicate_rate", 0)))),
        "revision_rate": float(env_or("REVISION_RATE", str(soak.get("revision_rate", 0)))),
        # Older specs do not attest to the managed conflict contract. Only an
        # explicit true (or an environment opt-in) makes write retries safe.
        "managed_ingest": env_or("MANAGED_INGEST", str(soak.get("managed_ingest") is True)).strip().lower() in ("1", "true", "yes"),
        "reports_dir": env_or("REPORTS_DIR", "/reports"),
        "dynamic_indexes": env_flag("DYNAMIC_INDEXES"),
        "indexes": spec.get("indexes") or [],
        "target_rate_rows_per_sec": float(env_or("TARGET_RATE_ROWS_PER_SEC", str(soak.get("target_rate_rows_per_sec", 0)))),
        "query_concurrency": int(env_or("QUERY_CONCURRENCY", str(soak.get("query_concurrency", soak.get("concurrency", 8))))),
        "table_properties": dict(table.get("properties") or {}),
        "config_id": env_or("LOADTEST_CONFIG_ID", str(spec.get("id") or "stock")),
    }


def catalog_settings(spec: dict[str, Any]) -> dict[str, Any]:
    table = spec["table"]
    return {
        "polaris_uri": env_or("POLARIS_URI", "http://polaris:8181/api/catalog"),
        "catalog_name": env_or("CATALOG_NAME", "loadtest"),
        "client_id": env_or("ROOT_CLIENT_ID", "root"),
        "client_secret": env_or("ROOT_CLIENT_SECRET", "s3cr3t"),
        "namespace": str(table["namespace"]),
        "table_name": str(table["name"]),
        "format_version": int(table.get("format_version", 3)),
        "schema": table["schema"],
        "partition": list(table.get("partition") or []),
        "properties": dict(table.get("properties") or {}),
    }
