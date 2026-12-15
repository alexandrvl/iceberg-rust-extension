import hashlib
import random
import time
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, List, Tuple

READING_TYPES = ["ACTIVE_IMPORT", "ACTIVE_EXPORT"]
STATUSES = ["ESTIMATED", "VALIDATED"]


def make_surrogate_key(eic: str, interval_start: str, reading_type: str, value: float, status: str) -> str:
    """MoR primary key. Includes value and status so either change is a new row, not an in-place overwrite."""
    payload = f"{eic}#{interval_start}#{reading_type}#{value:.4f}#{status}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def make_interval_id(eic: str, interval_start: str, reading_type: str) -> str:
    """Business key for one meter interval. Does not include value or status."""
    return f"{eic}#{interval_start}#{reading_type}"


def is_active_flag(value: Any) -> bool:
    if value is True or value == 1:
        return True
    if isinstance(value, str) and value.strip().lower() in ("true", "1", "yes"):
        return True
    return False


def choose_successor(prev_value: float, prev_status: str) -> Tuple[float, str]:
    """Next reading for the same interval_id. Always changes value, status, or both so the surrogate key changes."""
    change_value = random.random() < 0.7
    change_status = (not change_value) or random.random() < 0.5
    new_status = prev_status
    if change_status:
        new_status = "VALIDATED" if prev_status == "ESTIMATED" else "ESTIMATED"
    new_val = prev_value
    if change_value or new_status == prev_status:
        delta = random.uniform(0.1, 5.0)
        if random.random() < 0.5:
            delta = -delta
        new_val = round(prev_value + delta, 4)
        if new_val == prev_value:
            new_val = round(prev_value + 0.1, 4)
        if new_val < 0:
            new_val = round(abs(new_val) + 0.1, 4)
    return new_val, new_status


def previous_active_rows(
    interval_id: str,
    query_rows: List[Dict[str, Any]],
    local: Dict[str, Any],
) -> List[Dict[str, Any]]:
    """
    Rows that must be MoR-deactivated before inserting a successor.

    The live primary key is the last surrogate this worker wrote. Query replicas lag
    the writer, so a lookup can still show an older surrogate as active. Rewriting
    that older key does not add an inactive row (it is already inactive on the
    writer) and leaves the real live row active. Deactivate the local key, and any
    queried active key only when it is that same surrogate.
    """
    local_row = {
        "surrogate_key": local["surrogate_key"],
        "interval_id": interval_id,
        "value": local["value"],
        "status": local["status"],
        "active": True,
    }
    local_sk = local["surrogate_key"]
    for row in query_rows:
        if row.get("interval_id") != interval_id or not is_active_flag(row.get("active")):
            continue
        if row.get("surrogate_key") == local_sk:
            merged = dict(local_row)
            if row.get("value") is not None:
                merged["value"] = row["value"]
            if row.get("status") is not None:
                merged["status"] = row["status"]
            return [merged]
    return [local_row]


class SmartMeterDataGenerator:
    def __init__(
        self,
        worker_id: int,
        total_workers: int,
        simulated_customers: int,
        duplicate_rate: float = 0.05,
        revision_rate: float = 0.03,
        history_buffer_size: int = 10000,
    ):
        self.worker_id = worker_id
        self.total_workers = total_workers
        self.simulated_customers = simulated_customers
        self.duplicate_rate = duplicate_rate
        self.revision_rate = revision_rate
        self.history_buffer_size = history_buffer_size
        
        # Shard customers exclusively per worker
        step = max(1, simulated_customers // total_workers)
        self.cust_start = worker_id * step + 1
        self.cust_end = (worker_id + 1) * step if worker_id < total_workers - 1 else simulated_customers
        self.num_cust = max(1, self.cust_end - self.cust_start + 1)
        
        # Track interval slot index per customer: [0 .. num_cust - 1]
        self.cust_interval_index = [0] * self.num_cust
        self.cust_cursor = 0
        
        # Base interval start time: 2026-12-05 00:00:00 UTC
        self.base_time = datetime(2026, 12, 5, 0, 0, 0, tzinfo=timezone.utc)
        
        # Track current state per interval_id to avoid resurrecting superseded readings
        # interval_id -> { surrogate_key, eic, interval_start, interval_end, reading_type, value, status }
        self.interval_state: Dict[str, Dict[str, Any]] = {}
        self.interval_keys: List[str] = []
        # Every surrogate this worker has emitted. A successor that returns to an
        # earlier value and status is the same primary key; MoR would replace the
        # inactive row instead of keeping it.
        self.used_surrogates: set[str] = set()

    def allocate_surrogate(self, eic: str, start_ts: str, reading_type: str, value: float, status: str) -> Tuple[float, str, str]:
        """A surrogate this worker has not emitted. Bumps `value` by 0.0001 when the candidate was already used."""
        val = round(value, 4)
        for _ in range(100_000):
            sk = make_surrogate_key(eic, start_ts, reading_type, val, status)
            if sk not in self.used_surrogates:
                self.used_surrogates.add(sk)
                return val, status, sk
            val = round(val + 0.0001, 4)
        raise RuntimeError(f"could not allocate a unique surrogate for {eic} {start_ts} {reading_type}")

    def next_customer_slot(self) -> Tuple[str, str, str, str]:
        idx = self.cust_cursor % self.num_cust
        cid = self.cust_start + idx
        slot_idx = self.cust_interval_index[idx]
        
        # Advance cursor and interval
        self.cust_cursor += 1
        self.cust_interval_index[idx] += 1
        
        eic = f"10Y-CUSTOMER-{cid:07d}"
        r_type = READING_TYPES[cid % len(READING_TYPES)]
        slot = self.base_time + timedelta(minutes=15 * slot_idx)
        slot_end = slot + timedelta(minutes=15)
        return eic, r_type, slot.strftime("%Y-%m-%dT%H:%M:%S"), slot_end.strftime("%Y-%m-%dT%H:%M:%S")

    async def _lookup_interval_rows(
        self,
        session: Any,
        rest_url: str,
        read_token: str,
        table_ns: str,
        table_name: str,
        interval_ids: List[str],
        oracle: Any,
    ) -> List[Dict[str, Any]]:
        if not interval_ids:
            return []
        query_url = f"{rest_url}/v1/tables/{table_ns}/{table_name}/query"
        query_payload = {
            "column": "interval_id",
            "keys": interval_ids,
            "select": ["surrogate_key", "interval_id", "value", "status", "active"],
        }
        t0 = time.time()
        try:
            import aiohttp

            async with session.post(
                query_url,
                json=query_payload,
                headers={"Authorization": f"Bearer {read_token}", "Content-Type": "application/json"},
                timeout=aiohttp.ClientTimeout(total=20),
            ) as resp:
                q_lat = (time.time() - t0) * 1000.0
                if resp.status != 200:
                    oracle.record_query(q_lat, success=False)
                    return []
                data = await resp.json()
                oracle.record_query(q_lat, success=True)
                return data.get("rows") or []
        except Exception:
            oracle.record_query((time.time() - t0) * 1000.0, success=False)
            return []

    async def generate_batch(
        self,
        session: Any,
        rest_url: str,
        read_token: str,
        table_ns: str,
        table_name: str,
        target_size: int,
        oracle: Any,
        lookup: Any = None,
    ) -> Tuple[List[Dict[str, Any]], int, int, int, int, List[Dict[str, Any]]]:
        """
        Generates a batch of size target_size for this worker's partitioned customers.
        Returns:
            (records, fresh_count, duplicate_count, revision_count, deactivation_count, sample_records)
        """
        records_by_pk: Dict[str, Dict[str, Any]] = {}
        samples: List[Dict[str, Any]] = []
        fresh_count = 0
        duplicate_count = 0
        revision_count = 0
        deactivation_count = 0
        
        now_str = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")

        # 1. Revisions: look up the live row by interval_id (not the new surrogate_key),
        # deactivate every currently-active PK for that interval, then insert the successor.
        if self.interval_keys and random.random() < 0.8:
            num_revisions = max(1, int(target_size * self.revision_rate))
            candidates = random.sample(self.interval_keys, min(num_revisions, len(self.interval_keys)))
            if lookup is not None:
                query_rows = await lookup(candidates)
            else:
                query_rows = await self._lookup_interval_rows(
                    session, rest_url, read_token, table_ns, table_name, candidates, oracle
                )

            for interval_id in candidates:
                item = self.interval_state.get(interval_id)
                if not item:
                    continue
                prev_rows = previous_active_rows(interval_id, query_rows, item)
                eic = item["eic"]
                start_ts = item["interval_start"]
                end_ts = item["interval_end"]
                r_type = item["reading_type"]
                cand_val, cand_status = choose_successor(float(item["value"]), str(item["status"]))
                new_val, new_status, new_sk = self.allocate_surrogate(eic, start_ts, r_type, cand_val, cand_status)

                for prev in prev_rows:
                    prev_sk = prev["surrogate_key"]
                    if prev_sk == new_sk:
                        continue
                    prev_val = float(prev.get("value", item["value"]))
                    prev_status = str(prev.get("status", item["status"]))
                    records_by_pk[prev_sk] = {
                        "surrogate_key": prev_sk,
                        "interval_id": interval_id,
                        "eic_code": eic,
                        "interval_start": start_ts,
                        "interval_end": end_ts,
                        "reading_type": r_type,
                        "value": prev_val,
                        "status": prev_status,
                        "active": False,
                        "received_at": now_str,
                    }
                    deactivation_count += 1

                rev_rec = {
                    "surrogate_key": new_sk,
                    "interval_id": interval_id,
                    "eic_code": eic,
                    "interval_start": start_ts,
                    "interval_end": end_ts,
                    "reading_type": r_type,
                    "value": new_val,
                    "status": new_status,
                    "active": True,
                    "received_at": now_str,
                }
                records_by_pk[new_sk] = rev_rec
                revision_count += 1
                self.interval_state[interval_id] = {
                    "surrogate_key": new_sk,
                    "eic": eic,
                    "interval_start": start_ts,
                    "interval_end": end_ts,
                    "reading_type": r_type,
                    "value": new_val,
                    "status": new_status,
                }
                samples.append(rev_rec)

        # 2. Handle Duplicates (retransmit the CURRENT active reading of the interval)
        if self.interval_keys and random.random() < 0.9:
            num_dups = max(1, int(target_size * self.duplicate_rate))
            dup_candidates = random.sample(self.interval_keys, min(num_dups, len(self.interval_keys)))
            for interval_id in dup_candidates:
                item = self.interval_state.get(interval_id)
                if not item:
                    continue
                sk = item["surrogate_key"]
                if sk not in records_by_pk:
                    dup_rec = {
                        "surrogate_key": sk,
                        "interval_id": interval_id,
                        "eic_code": item["eic"],
                        "interval_start": item["interval_start"],
                        "interval_end": item["interval_end"],
                        "reading_type": item["reading_type"],
                        "value": item["value"],
                        "status": item["status"],
                        "active": True,
                        "received_at": now_str,
                    }
                    records_by_pk[sk] = dup_rec
                    duplicate_count += 1

        # 3. Fill remainder of batch with Fresh Readings for this worker's customers
        while len(records_by_pk) < target_size:
            eic, r_type, start_ts, end_ts = self.next_customer_slot()
            val = round(random.uniform(0.5, 45.0), 4)
            status = "ESTIMATED"
            val, status, sk = self.allocate_surrogate(eic, start_ts, r_type, val, status)
            iid = make_interval_id(eic, start_ts, r_type)

            rec = {
                "surrogate_key": sk,
                "interval_id": iid,
                "eic_code": eic,
                "interval_start": start_ts,
                "interval_end": end_ts,
                "reading_type": r_type,
                "value": val,
                "status": status,
                "active": True,
                "received_at": now_str,
            }
            records_by_pk[sk] = rec
            fresh_count += 1
            
            # Save state for this interval
            self.interval_state[iid] = {
                "surrogate_key": sk,
                "eic": eic,
                "interval_start": start_ts,
                "interval_end": end_ts,
                "reading_type": r_type,
                "value": val,
                "status": status,
            }
            if len(self.interval_keys) < self.history_buffer_size:
                self.interval_keys.append(iid)
            else:
                idx = random.randint(0, self.history_buffer_size - 1)
                old_evicted = self.interval_keys[idx]
                self.interval_state.pop(old_evicted, None)
                self.interval_keys[idx] = iid
                
            if random.random() < 0.05 and len(samples) < 20:
                samples.append(rec)

        records = list(records_by_pk.values())
        return records, fresh_count, duplicate_count, revision_count, deactivation_count, samples
