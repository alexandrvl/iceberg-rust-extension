import asyncio
import time
from typing import Any, Dict, List, Optional
import aiohttp
import trino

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
        self.full_table = f"{trino_catalog}.{trino_schema}.{table_name}"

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
            last["pass"] = self._indexes_healthy(indexes, dynamic_indexes)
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
    def _indexes_healthy(indexes: List[Any], dynamic_indexes: bool) -> bool:
        if not indexes or not all(idx.get("synced") is True for idx in indexes):
            return False
        names = {idx.get("name") for idx in indexes}
        if dynamic_indexes:
            if "idx_interval_id" in names:
                return False
            return "idx_surrogate_key" in names and any(
                idx.get("origin") == "auto" and idx.get("column") == "interval_id" for idx in indexes
            )
        return "idx_surrogate_key" in names and "idx_interval_id" in names

    def run_trino_invariants(self, expected_metrics: Dict[str, Any]) -> Dict[str, Any]:
        conn = trino.dbapi.connect(
            host=self.trino_host,
            port=self.trino_port,
            user=self.trino_user,
            catalog=self.trino_catalog,
            schema=self.trino_schema,
        )
        cur = conn.cursor()
        checks = {}

        try:
            # Check 1: Total Row Count
            cur.execute(f"SELECT count(*) FROM {self.full_table}")
            actual_total = cur.fetchone()[0]
            expected_total = expected_metrics["expected_total_rows"]
            checks["total_rows"] = {
                "expected": expected_total,
                "actual": actual_total,
                "pass": (actual_total == expected_total),
            }

            # Check 2: Active Row Count
            cur.execute(f"SELECT count(*) FROM {self.full_table} WHERE active = true")
            actual_active = cur.fetchone()[0]
            expected_active = expected_metrics["expected_active_rows"]
            checks["active_rows"] = {
                "expected": expected_active,
                "actual": actual_active,
                "pass": (actual_active == expected_active),
            }

            # Check 3: Inactive Row Count
            cur.execute(f"SELECT count(*) FROM {self.full_table} WHERE active = false")
            actual_inactive = cur.fetchone()[0]
            expected_inactive = expected_metrics["expected_inactive_rows"]
            checks["inactive_rows"] = {
                "expected": expected_inactive,
                "actual": actual_inactive,
                "pass": (actual_inactive == expected_inactive),
            }

            # Check 4: Zero Duplicate Primary Keys (surrogate_key)
            dup_pk_sql = f"""
                SELECT count(*) FROM (
                    SELECT surrogate_key FROM {self.full_table}
                    GROUP BY surrogate_key HAVING count(*) > 1
                )
            """
            cur.execute(dup_pk_sql)
            dup_pks = cur.fetchone()[0]
            checks["duplicate_primary_keys"] = {
                "expected": 0,
                "actual": dup_pks,
                "pass": (dup_pks == 0),
            }

            # Check 5: Exactly One Active Record Per Interval
            dup_active_sql = f"""
                SELECT count(*) FROM (
                    SELECT interval_id FROM {self.full_table}
                    WHERE active = true
                    GROUP BY interval_id HAVING count(*) > 1
                )
            """
            cur.execute(dup_active_sql)
            dup_active = cur.fetchone()[0]
            checks["multiple_active_per_interval"] = {
                "expected": 0,
                "actual": dup_active,
                "pass": (dup_active == 0),
            }

            # Check 6: Zero Gaps in 15-Minute Intervals per Meter
            interval_gap_sql = f"""
                SELECT count(*) FROM (
                    SELECT eic_code, reading_type, interval_start,
                           LAG(interval_start) OVER (
                               PARTITION BY eic_code, reading_type
                               ORDER BY interval_start
                           ) as prev_start
                    FROM {self.full_table}
                    WHERE active = true
                )
                WHERE prev_start IS NOT NULL
                  AND date_diff('minute', prev_start, interval_start) != 15
            """
            cur.execute(interval_gap_sql)
            interval_gaps = cur.fetchone()[0]
            checks["interval_gaps"] = {
                "expected": 0,
                "actual": interval_gaps,
                "pass": (interval_gaps == 0),
            }

        finally:
            cur.close()
            conn.close()

        return checks

    async def cross_validate_lookups(
        self,
        session: aiohttp.ClientSession,
        sample_states: Dict[str, Dict[str, Any]],
        max_samples: int = 100,
    ) -> Dict[str, Any]:
        """
        Cross-validates point lookups between Trino SQL and Iceberg REST server index.
        """
        conn = trino.dbapi.connect(
            host=self.trino_host,
            port=self.trino_port,
            user=self.trino_user,
            catalog=self.trino_catalog,
            schema=self.trino_schema,
        )
        cur = conn.cursor()
        
        sampled_iids = list(sample_states.keys())[:max_samples]
        mismatches = 0
        total_checked = 0
        
        try:
            for iid in sampled_iids:
                # 1. Trino SQL query
                sql = f"SELECT surrogate_key, value, status, active FROM {self.full_table} WHERE interval_id = '{iid}'"
                cur.execute(sql)
                trino_rows = cur.fetchall()
                trino_set = set((r[0], round(float(r[1]), 4), str(r[2]), bool(r[3])) for r in trino_rows)
                
                # 2. REST server query
                query_url = f"{self.rest_url}/v1/tables/{self.trino_schema}/{self.table_name}/query"
                payload = {
                    "column": "interval_id",
                    "keys": [iid],
                    "select": ["surrogate_key", "value", "status", "active"]
                }
                headers = {"Authorization": f"Bearer {self.read_token}", "Content-Type": "application/json"}
                
                async with session.post(query_url, json=payload, headers=headers) as resp:
                    if resp.status != 200:
                        mismatches += 1
                        continue
                    data = await resp.json()
                    rest_rows = data.get("rows", [])
                    rest_set = set((r["surrogate_key"], round(float(r["value"]), 4), str(r["status"]), bool(r["active"])) for r in rest_rows)
                    
                    if trino_set != rest_set:
                        mismatches += 1
                
                total_checked += 1
        finally:
            cur.close()
            conn.close()

        return {
            "total_checked": total_checked,
            "mismatches": mismatches,
            "pass": (mismatches == 0 and total_checked > 0),
        }
