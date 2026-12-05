import hashlib
import random
import time
from datetime import datetime, timezone, timedelta
from typing import List, Dict, Any, Tuple, Optional
import aiohttp

READING_TYPES = ["ACTIVE_IMPORT", "ACTIVE_EXPORT"]

def make_surrogate_key(eic: str, interval_start: str, reading_type: str, value: float) -> str:
    # Deterministic SHA-256 surrogate key
    payload = f"{eic}#{interval_start}#{reading_type}#{value:.4f}".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()

def make_interval_id(eic: str, interval_start: str, reading_type: str) -> str:
    return f"{eic}#{interval_start}#{reading_type}"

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

    async def generate_batch(
        self,
        session: aiohttp.ClientSession,
        rest_url: str,
        read_token: str,
        table_ns: str,
        table_name: str,
        target_size: int,
        oracle: Any,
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

        # 1. Handle Revisions (batch-lookup previous readings via secondary index idx_interval_id)
        if self.interval_keys and random.random() < 0.8:
            num_revisions = max(1, int(target_size * self.revision_rate))
            # Pick candidates that are currently ESTIMATED
            candidates_sample = random.sample(self.interval_keys, min(num_revisions * 3, len(self.interval_keys)))
            candidates = [
                iid for iid in candidates_sample
                if self.interval_state.get(iid, {}).get("status") == "ESTIMATED"
            ][:num_revisions]
            
            if candidates:
                query_url = f"{rest_url}/v1/tables/{table_ns}/{table_name}/query"
                query_payload = {
                    "column": "interval_id",
                    "keys": candidates,
                    "select": ["surrogate_key", "interval_id", "value", "status", "active"]
                }
                
                t0 = time.time()
                try:
                    async with session.post(
                        query_url,
                        json=query_payload,
                        headers={"Authorization": f"Bearer {read_token}", "Content-Type": "application/json"},
                        timeout=aiohttp.ClientTimeout(total=20)
                    ) as resp:
                        q_lat = (time.time() - t0) * 1000.0
                        if resp.status == 200:
                            data = await resp.json()
                            oracle.record_query(q_lat, success=True)
                            rows = data.get("rows", [])
                            # Map active row by interval_id
                            active_by_iid = {
                                r["interval_id"]: r for r in rows if r.get("active") is True
                            }
                            
                            for interval_id in candidates:
                                active_row = active_by_iid.get(interval_id)
                                item = self.interval_state.get(interval_id)
                                if not active_row or not item:
                                    continue

                                eic = item["eic"]
                                start_ts = item["interval_start"]
                                end_ts = item["interval_end"]
                                r_type = item["reading_type"]
                                prev_sk = active_row["surrogate_key"]
                                prev_val = float(active_row["value"])
                                
                                # A. Deactivate old value
                                deact_rec = {
                                    "surrogate_key": prev_sk,
                                    "interval_id": interval_id,
                                    "eic_code": eic,
                                    "interval_start": start_ts,
                                    "interval_end": end_ts,
                                    "reading_type": r_type,
                                    "value": prev_val,
                                    "status": "ESTIMATED",
                                    "active": False,
                                    "received_at": now_str,
                                }
                                
                                # B. Revised new value (VALIDATED)
                                new_val = round(prev_val + random.uniform(0.1, 5.0), 4)
                                new_sk = make_surrogate_key(eic, start_ts, r_type, new_val)
                                rev_rec = {
                                    "surrogate_key": new_sk,
                                    "interval_id": interval_id,
                                    "eic_code": eic,
                                    "interval_start": start_ts,
                                    "interval_end": end_ts,
                                    "reading_type": r_type,
                                    "value": new_val,
                                    "status": "VALIDATED",
                                    "active": True,
                                    "received_at": now_str,
                                }
                                
                                records_by_pk[prev_sk] = deact_rec
                                records_by_pk[new_sk] = rev_rec
                                deactivation_count += 1
                                revision_count += 1

                                # Update state to the new validated reading
                                self.interval_state[interval_id] = {
                                    "surrogate_key": new_sk,
                                    "eic": eic,
                                    "interval_start": start_ts,
                                    "interval_end": end_ts,
                                    "reading_type": r_type,
                                    "value": new_val,
                                    "status": "VALIDATED",
                                }
                                
                                samples.append(rev_rec)
                        else:
                            oracle.record_query(q_lat, success=False)
                except Exception:
                    oracle.record_query((time.time() - t0) * 1000.0, success=False)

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
            sk = make_surrogate_key(eic, start_ts, r_type, val)
            iid = make_interval_id(eic, start_ts, r_type)
            
            if sk in records_by_pk:
                continue
                
            rec = {
                "surrogate_key": sk,
                "interval_id": iid,
                "eic_code": eic,
                "interval_start": start_ts,
                "interval_end": end_ts,
                "reading_type": r_type,
                "value": val,
                "status": "ESTIMATED",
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
                "status": "ESTIMATED",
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
