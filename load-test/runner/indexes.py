"""Create user indexes through iceberg-rest-server HTTP (not IndexManager)."""

from __future__ import annotations

from typing import Any

import aiohttp


def _headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


def _index_url(rest_url: str, namespace: str, table: str) -> str:
    return f"{rest_url.rstrip('/')}/v1/tables/{namespace}/{table}/indexes"


async def list_index_names(
    session: aiohttp.ClientSession,
    rest_url: str,
    token: str,
    namespace: str,
    table: str,
) -> list[str]:
    url = _index_url(rest_url, namespace, table)
    async with session.get(url, headers=_headers(token), timeout=aiohttp.ClientTimeout(total=30)) as resp:
        body = await resp.json()
        if resp.status >= 400:
            raise RuntimeError(f"list indexes HTTP {resp.status}: {body}")
        return [idx.get("name") for idx in body.get("indexes") or [] if idx.get("name")]


async def create_index(
    session: aiohttp.ClientSession,
    rest_url: str,
    token: str,
    namespace: str,
    table: str,
    spec: dict[str, Any],
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "name": spec["name"],
        "column": spec["column"],
        "buckets": int(spec.get("buckets") or 16),
    }
    included = spec.get("included") or []
    if included:
        payload["included"] = list(included)
    strategy = spec.get("strategy")
    if strategy:
        payload["strategy"] = str(strategy).strip().lower()
    for prop in ("page_size_bytes", "page_row_limit", "row_group_size_bytes", "row_group_row_limit"):
        if prop in spec:
            payload[prop] = int(spec[prop])
    url = _index_url(rest_url, namespace, table)
    timeout = aiohttp.ClientTimeout(total=120)
    async with session.post(url, json=payload, headers=_headers(token), timeout=timeout) as resp:
        body = await resp.json()
        if resp.status >= 400:
            raise RuntimeError(f"create index {spec['name']} HTTP {resp.status}: {body}")
        return body


async def ensure_indexes(
    session: aiohttp.ClientSession,
    rest_url: str,
    token: str,
    namespace: str,
    table: str,
    indexes: list[dict[str, Any]],
    dynamic_indexes: bool,
) -> None:
    existing = set(await list_index_names(session, rest_url, token, namespace, table))
    if dynamic_indexes:
        print("DYNAMIC_INDEXES=1: skip operator covering indexes marked skip_if_dynamic.")
        print("MoR still needs a PK index (never auto-created).")
    for spec in indexes:
        name = spec["name"]
        if spec.get("skip_if_dynamic") and dynamic_indexes:
            print(f"Skipping covering index `{name}`; expect auto_{spec['column']} from query history.")
            continue
        if name in existing:
            print(f"Secondary index `{name}` already exists.")
            continue
        print(f"Creating secondary index `{name}` on `{spec['column']}` via REST...")
        created = await create_index(session, rest_url, token, namespace, table, spec)
        print(f"Secondary index `{name}` created: {created}")
        existing.add(name)
