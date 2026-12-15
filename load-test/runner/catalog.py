"""Iceberg REST Catalog calls against PolarIS (namespace + table only)."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import aiohttp

from catalog_init import format_version_of, init_action, snapshot_count
from config import catalog_settings, load_spec


def _headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


def _root(uri: str, prefix: str) -> str:
    return f"{uri.rstrip('/')}/v1/{prefix}"


async def fetch_polaris_token(session: aiohttp.ClientSession, uri: str, client_id: str, client_secret: str) -> str:
    url = f"{uri.rstrip('/')}/v1/oauth/tokens"
    data = {
        "grant_type": "client_credentials",
        "client_id": client_id,
        "client_secret": client_secret,
        "scope": "PRINCIPAL_ROLE:ALL",
    }
    async with session.post(url, data=data, timeout=aiohttp.ClientTimeout(total=10)) as resp:
        body = await resp.json()
        if resp.status >= 400:
            raise RuntimeError(f"Polaris token HTTP {resp.status}: {body}")
        token = body.get("access_token")
        if not token:
            raise RuntimeError("missing access_token in PolarIS response")
        return token


async def wait_for_token(session: aiohttp.ClientSession, cfg: dict[str, Any], attempts: int = 30) -> str:
    last = "no attempt"
    for attempt in range(1, attempts + 1):
        try:
            token = await fetch_polaris_token(session, cfg["polaris_uri"], cfg["client_id"], cfg["client_secret"])
            print(f"Obtained PolarIS OAuth token on attempt {attempt}")
            return token
        except Exception as exc:
            last = str(exc)
            print(f"Attempt {attempt}/{attempts} failed: {exc}. Retrying in 2 seconds...")
            await asyncio.sleep(2)
    raise RuntimeError(f"Failed to obtain PolarIS OAuth token after {attempts} attempts: {last}")


def iceberg_schema(columns: list[dict[str, Any]]) -> dict[str, Any]:
    fields = []
    for i, col in enumerate(columns, start=1):
        field_id = int(col.get("id") or i)
        fields.append(
            {
                "id": field_id,
                "name": col["name"],
                "required": bool(col.get("required", True)),
                "type": col["type"],
            }
        )
    return {"type": "struct", "fields": fields}


def _field_ids_by_name(columns: list[dict[str, Any]]) -> dict[str, int]:
    ids: dict[str, int] = {}
    for i, col in enumerate(columns, start=1):
        ids[str(col["name"])] = int(col.get("id") or i)
    return ids


def iceberg_partition_spec(columns: list[dict[str, Any]], partition: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Build an Iceberg REST partition-spec from YAML `table.partition` entries."""
    if not partition:
        return None
    ids = _field_ids_by_name(columns)
    fields = []
    for i, part in enumerate(partition, start=1000):
        source = str(part["source"])
        source_id = ids[source]
        fields.append(
            {
                "source-id": source_id,
                "field-id": int(part.get("field_id") or i),
                "name": str(part["name"]),
                "transform": str(part["transform"]).strip().lower(),
            }
        )
    return {"spec-id": 0, "fields": fields}


async def _exists(session: aiohttp.ClientSession, url: str, token: str) -> bool:
    async with session.get(url, headers=_headers(token), timeout=aiohttp.ClientTimeout(total=15)) as resp:
        if resp.status == 404:
            return False
        if resp.status >= 400:
            body = await resp.text()
            raise RuntimeError(f"GET {url} HTTP {resp.status}: {body}")
        return True


async def ensure_namespace(session: aiohttp.ClientSession, cfg: dict[str, Any], token: str) -> None:
    root = _root(cfg["polaris_uri"], cfg["catalog_name"])
    ns = cfg["namespace"]
    if await _exists(session, f"{root}/namespaces/{ns}", token):
        print(f"Namespace `{ns}` already exists.")
        return
    print(f"Creating namespace `{ns}`...")
    payload = {"namespace": [ns], "properties": {}}
    async with session.post(
        f"{root}/namespaces",
        json=payload,
        headers=_headers(token),
        timeout=aiohttp.ClientTimeout(total=30),
    ) as resp:
        body = await resp.text()
        if resp.status in (200, 201) or resp.status == 409:
            print(f"Namespace `{ns}` ready.")
            return
        raise RuntimeError(f"create namespace HTTP {resp.status}: {body}")


async def _load_table(session: aiohttp.ClientSession, url: str, token: str) -> dict[str, Any] | None:
    async with session.get(url, headers=_headers(token), timeout=aiohttp.ClientTimeout(total=15)) as resp:
        body = await resp.text()
        if resp.status == 404:
            return None
        if resp.status >= 400:
            raise RuntimeError(f"GET {url} HTTP {resp.status}: {body}")
        return json.loads(body)


async def ensure_table(session: aiohttp.ClientSession, cfg: dict[str, Any], token: str) -> None:
    root = _root(cfg["polaris_uri"], cfg["catalog_name"])
    ns = cfg["namespace"]
    name = cfg["table_name"]
    url = f"{root}/namespaces/{ns}/tables/{name}"
    existing = await _load_table(session, url, token)
    if init_action(existing) == "leave":
        assert existing is not None
        version = format_version_of(existing)
        snaps = snapshot_count(existing)
        if version == 2 and snaps > 0:
            print(
                f"Table `{ns}.{name}` is format v2 with {snaps} snapshot(s). "
                "Leaving it. Format v3 is irreversible; init does not upgrade."
            )
        else:
            print(f"Table `{ns}.{name}` already exists (format-version={version}). Leaving it.")
        return
    props = {"format-version": str(cfg["format_version"])}
    for key, value in (cfg.get("properties") or {}).items():
        props[str(key)] = str(value)
    partition_spec = iceberg_partition_spec(cfg["schema"], cfg.get("partition") or [])
    print(
        f"Creating table `{ns}.{name}` (format-version={cfg['format_version']}"
        f", partition_fields={len(partition_spec['fields']) if partition_spec else 0})..."
    )
    payload: dict[str, Any] = {
        "name": name,
        "schema": iceberg_schema(cfg["schema"]),
        "stage-create": False,
        "properties": props,
    }
    if partition_spec is not None:
        payload["partition-spec"] = partition_spec
    async with session.post(
        f"{root}/namespaces/{ns}/tables",
        json=payload,
        headers=_headers(token),
        timeout=aiohttp.ClientTimeout(total=60),
    ) as resp:
        body = await resp.text()
        if resp.status in (200, 201) or resp.status == 409:
            print(f"Table `{ns}.{name}` ready.")
            return
        raise RuntimeError(f"create table HTTP {resp.status}: {body}")


async def init_catalog() -> None:
    spec = load_spec()
    cfg = catalog_settings(spec)
    print(f"Load-test catalog init from {spec.get('_path')}")
    print(f"Waiting for PolarIS catalog at {cfg['polaris_uri']}...")
    timeout = aiohttp.ClientTimeout(total=60)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        token = await wait_for_token(session, cfg)
        await ensure_namespace(session, cfg, token)
        await ensure_table(session, cfg, token)
    print("Catalog initialization completed.")
