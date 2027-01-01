from __future__ import annotations

import asyncio
import os
import re
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

# Names the report already prints. Order is the invariants.sql row order.
CHECK_NAMES: Tuple[str, ...] = (
    "total_rows",
    "active_rows",
    "inactive_rows",
    "duplicate_primary_keys",
    "multiple_active_per_interval",
    "interval_gaps",
)

_COUNT_EXPECTED = {
    "total_rows": "expected_total_rows",
    "active_rows": "expected_active_rows",
    "inactive_rows": "expected_inactive_rows",
}

_TABLE_TOKEN = "{{table}}"
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_LOOKUP_COLUMNS = ["interval_id", "surrogate_key", "value", "status", "active"]


def qualified_table(catalog: str, schema: str, table: str) -> str:
    parts = []
    for part in (catalog, schema, table):
        if not _IDENT.fullmatch(part):
            raise ValueError(f"refusing table identifier {part!r}")
        parts.append(part)
    return ".".join(parts)


def invariants_sql_path() -> Path:
    override = os.environ.get("INVARIANTS_SQL")
    if override:
        return Path(override)
    repo = Path(__file__).resolve().parent.parent / "sql" / "invariants.sql"
    packaged = Path("/app/sql/invariants.sql")
    if repo.is_file():
        return repo
    if packaged.is_file():
        return packaged
    raise FileNotFoundError(f"missing invariants SQL at {repo} or {packaged}")


def load_invariants_sql(table: str, path: Optional[Path] = None) -> str:
    sql_path = path or invariants_sql_path()
    text = sql_path.read_text(encoding="utf-8")
    if _TABLE_TOKEN not in text:
        raise ValueError(f"{sql_path} has no {_TABLE_TOKEN} placeholder")
    return text.replace(_TABLE_TOKEN, table)


def score_invariants(rows: Sequence[Dict[str, Any]], expected_metrics: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    """Apply oracle expectations in Python. `rows` are check_name + actual from Trino."""
    by_name = {row["check_name"]: row["actual"] for row in rows}
    unknown = set(by_name) - set(CHECK_NAMES)
    missing = set(CHECK_NAMES) - set(by_name)
    if unknown or missing:
        raise ValueError(f"invariant rows unknown={sorted(unknown)} missing={sorted(missing)}")
    checks: Dict[str, Dict[str, Any]] = {}
    for name in CHECK_NAMES:
        actual = int(by_name[name])
        if name in _COUNT_EXPECTED:
            expected = int(expected_metrics[_COUNT_EXPECTED[name]])
        else:
            expected = 0
        checks[name] = {"expected": expected, "actual": actual, "pass": actual == expected}
    return checks


def lookup_tuple(surrogate_key: Any, value: Any, status: Any, active: Any) -> Tuple[Any, float, str, bool]:
    return (surrogate_key, round(float(value), 4), str(status), bool(active))


def compare_lookups(ids: Sequence[str], trino_rows: Sequence[Sequence[Any]], rest_rows: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    trino_by: Dict[str, set] = {}
    for row in trino_rows:
        iid = str(row[0])
        trino_by.setdefault(iid, set()).add(lookup_tuple(row[1], row[2], row[3], row[4]))
    rest_by: Dict[str, set] = {}
    for row in rest_rows:
        iid = str(row["interval_id"])
        rest_by.setdefault(iid, set()).add(lookup_tuple(row["surrogate_key"], row["value"], row["status"], row["active"]))
    mismatches = 0
    for iid in ids:
        if trino_by.get(str(iid), set()) != rest_by.get(str(iid), set()):
            mismatches += 1
    total = len(ids)
    return {"total_checked": total, "mismatches": mismatches, "pass": mismatches == 0 and total > 0}


def verify_table_rows(
    invariants: Dict[str, Dict[str, Any]],
    expected_metrics: Dict[str, Any],
    index_health: Dict[str, Any],
) -> List[Tuple[str, Any, Any, bool]]:
    rows: List[Tuple[str, Any, Any, bool]] = []
    for name in CHECK_NAMES:
        res = invariants[name]
        rows.append((name, res["expected"], res["actual"], bool(res["pass"])))
    failed = expected_metrics.get("failed_write_requests", 0)
    rows.append(("failed_write_requests", 0, failed, failed == 0))
    synced = bool(index_health.get("pass"))
    rows.append(("index_health", "synced", "synced" if synced else "not_synced", synced))
    return rows


def verification_passed(
    invariants: Dict[str, Dict[str, Any]],
    expected_metrics: Dict[str, Any],
    index_health: Dict[str, Any],
    cross_validation: Dict[str, Any],
) -> bool:
    write_ok = expected_metrics.get("failed_write_requests", 0) == 0
    return (
        write_ok
        and bool(index_health.get("pass"))
        and all(check.get("pass", False) for check in invariants.values())
        and bool(cross_validation.get("pass"))
    )


def print_verify_table(rows: Sequence[Tuple[str, Any, Any, bool]]) -> None:
    print(f"{'check_name':<32} {'expected':>16} {'actual':>16} {'pass':>6}")
    for name, expected, actual, ok in rows:
        flag = "true" if ok else "false"
        print(f"{name:<32} {str(expected):>16} {str(actual):>16} {flag:>6}")


class TestVerifier:
    def __init__(
        self,
        rest_url: str,
        admin_token: str,
        read_token: str,
        trino_host: str,
        trino_port: int,
        trino_user: str,
        trino_catalog: str,
        trino_schema: str,
        table_name: str,
        connector: Optional[Callable[[], Any]] = None,
    ):
        self.rest_url = rest_url
        self.admin_token = admin_token
        self.read_token = read_token
        self.trino_host = trino_host
        self.trino_port = trino_port
        self.trino_user = trino_user
        self.trino_catalog = trino_catalog
        self.trino_schema = trino_schema
        self.table_name = table_name
        self.full_table = qualified_table(trino_catalog, trino_schema, table_name)
        self._connector = connector

    async def refresh_indexes(self, session: aiohttp.ClientSession) -> Dict[str, Any]:
        url = f"{self.rest_url}/v1/tables/{self.trino_schema}/{self.table_name}/indexes/refresh"
        headers = {"Authorization": f"Bearer {self.admin_token}", "Content-Type": "application/json"}
        t0 = time.time()
        async with session.post(url, headers=headers) as resp:
            dur = (time.time() - t0) * 1000.0
            data = await resp.json()
            return {"status": resp.status, "duration_ms": dur, "response": data}

    async def verify_indexes_health(
        self,
        session: aiohttp.ClientSession,
        dynamic_indexes: bool = False,
        wait_sec: float = 0.0,
        sample_keys: Optional[List[str]] = None,
        expected_indexes: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        deadline = time.time() + max(0.0, wait_sec)
        last: Dict[str, Any] = {"pass": False, "indexes": []}
        keys = [k for k in (sample_keys or []) if k]
        if dynamic_indexes and keys:
            # FlightRing is 256 samples and skips auto-create while writes > 64.
            # After a write-heavy soak, POST /query here so the writer can tick.
            print("  priming writer /query history for auto-index (flush write-heavy FlightRing)...")
            await self._poke_interval_queries(session, keys, n=200)
        while True:
            last = await self._list_indexes(session)
            indexes = last.get("indexes") or []
            last["pass"] = self._indexes_healthy(indexes, dynamic_indexes, expected_indexes)
            if last["pass"] or time.time() >= deadline:
                return last
            names = [idx.get("name") for idx in indexes]
            print(f"  waiting for auto_interval_id (have {names}); compact-first may delay create...")
            if keys:
                await self._poke_interval_queries(session, keys, n=32)
            await asyncio.sleep(5)

    async def _list_indexes(self, session: aiohttp.ClientSession) -> Dict[str, Any]:
        url = f"{self.rest_url}/v1/tables/{self.trino_schema}/{self.table_name}/indexes"
        headers = {"Authorization": f"Bearer {self.read_token}", "Content-Type": "application/json"}
        async with session.get(url, headers=headers) as resp:
            if resp.status != 200:
                body = await resp.text()
                return {"pass": False, "error": f"HTTP {resp.status}: {body}", "indexes": []}
            data = await resp.json()
            return {"pass": False, "indexes": data.get("indexes", [])}

    async def _poke_interval_queries(self, session: aiohttp.ClientSession, keys: List[str], n: int) -> None:
        import aiohttp

        url = f"{self.rest_url}/v1/tables/{self.trino_schema}/{self.table_name}/query"
        headers = {"Authorization": f"Bearer {self.read_token}", "Content-Type": "application/json"}

        async def one(iid: str) -> None:
            payload = {"column": "interval_id", "keys": [iid], "select": ["surrogate_key"]}
            try:
                async with session.post(url, json=payload, headers=headers, timeout=aiohttp.ClientTimeout(total=30)) as resp:
                    await resp.read()
            except Exception:
                pass

        chosen = [keys[i % len(keys)] for i in range(n)]
        await asyncio.gather(*[one(k) for k in chosen])

    @staticmethod
    def _indexes_healthy(
        indexes: List[Any],
        dynamic_indexes: bool,
        expected_indexes: Optional[List[str]] = None,
    ) -> bool:
        if not indexes or not all(idx.get("synced") is True for idx in indexes):
            return False
        names = {idx.get("name") for idx in indexes}
        if dynamic_indexes:
            if "idx_interval_id" in names:
                return False
            return "idx_surrogate_key" in names and any(
                idx.get("origin") == "auto" and idx.get("column") == "interval_id" for idx in indexes
            )
        expected = [name for name in (expected_indexes or []) if name]
        if expected:
            return all(name in names for name in expected)
        return "idx_surrogate_key" in names and "idx_interval_id" in names

    def _connect(self):
        if self._connector is not None:
            return self._connector()
        import trino

        return trino.dbapi.connect(
            host=self.trino_host,
            port=self.trino_port,
            user=self.trino_user,
            catalog=self.trino_catalog,
            schema=self.trino_schema,
        )

    def run_trino_invariants(self, expected_metrics: Dict[str, Any]) -> Dict[str, Any]:
        sql = load_invariants_sql(self.full_table)
        conn = self._connect()
        cur = conn.cursor()
        try:
            cur.execute(sql)
            fetched = cur.fetchall()
        finally:
            cur.close()
            conn.close()
        rows = [{"check_name": row[0], "actual": row[1]} for row in fetched]
        return score_invariants(rows, expected_metrics)

    async def verify(
        self,
        session: aiohttp.ClientSession,
        expected_metrics: Dict[str, Any],
        sample_records: Dict[str, Dict[str, Any]],
        dynamic_indexes: bool = False,
        max_samples: int = 200,
        expected_indexes: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """Run the soak checks and print one table.

        SQL rows come from invariants.sql. failed_write_requests and index health
        are not rows of meter_readings; they are appended for the operator.
        """
        wait_sec = 600.0 if dynamic_indexes else 0.0
        if dynamic_indexes:
            print("DYNAMIC_INDEXES: waiting up to 600s for auto_interval_id (compact-first ticks Skip first)...")
        print("Revalidating secondary index health and synchronization...")
        index_health = await self.verify_indexes_health(
            session,
            dynamic_indexes=dynamic_indexes,
            wait_sec=wait_sec,
            sample_keys=list(sample_records.keys()),
            expected_indexes=expected_indexes,
        )
        invariants = self.run_trino_invariants(expected_metrics)
        cross = await self.cross_validate_lookups(session, sample_records, max_samples=max_samples)
        print_verify_table(verify_table_rows(invariants, expected_metrics, index_health))
        return {
            "trino_invariants": invariants,
            "cross_validation": cross,
            "index_health": index_health,
            "passed": verification_passed(invariants, expected_metrics, index_health, cross),
        }

    async def cross_validate_lookups(
        self,
        session: aiohttp.ClientSession,
        sample_states: Dict[str, Dict[str, Any]],
        max_samples: int = 200,
    ) -> Dict[str, Any]:
        """One Trino query and one POST /query for the sampled interval ids.

        The id list is a bound array (`UNNEST(?)`), not interpolated into the SQL text.
        """
        sampled = [str(iid) for iid in list(sample_states.keys())[:max_samples]]
        if not sampled:
            return {"total_checked": 0, "mismatches": 0, "pass": False}

        sql = (
            "SELECT interval_id, surrogate_key, value, status, active "
            f"FROM {self.full_table} "
            "WHERE interval_id IN (SELECT id FROM UNNEST(?) AS u(id))"
        )
        conn = self._connect()
        cur = conn.cursor()
        try:
            cur.execute(sql, [sampled])
            trino_rows = cur.fetchall()
        finally:
            cur.close()
            conn.close()

        query_url = f"{self.rest_url}/v1/tables/{self.trino_schema}/{self.table_name}/query"
        payload = {"column": "interval_id", "keys": sampled, "select": list(_LOOKUP_COLUMNS)}
        headers = {"Authorization": f"Bearer {self.read_token}", "Content-Type": "application/json"}
        async with session.post(query_url, json=payload, headers=headers) as resp:
            if resp.status != 200:
                body = await resp.text()
                return {
                    "total_checked": len(sampled),
                    "mismatches": len(sampled),
                    "pass": False,
                    "error": f"HTTP {resp.status}: {body}",
                }
            data = await resp.json()
        return compare_lookups(sampled, trino_rows, data.get("rows", []))
