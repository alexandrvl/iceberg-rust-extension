import time
import threading
from typing import Dict, Any, List, Optional
import numpy as np

class AccountingOracle:
    def __init__(self, sample_limit: int = 1000):
        self.lock = threading.Lock()
        self.start_time = time.time()
        self.sample_limit = sample_limit
        
        # Accounting counts
        self.total_fresh_rows = 0
        self.total_duplicate_rows = 0
        self.total_revision_rows = 0
        self.total_deactivation_rows = 0
        
        # HTTP stats. total_write_requests is one logical submission.
        # write_attempts counts each POST, including a retry of the same rows.
        self.total_write_requests = 0
        self.write_attempts = 0
        self.successful_write_requests = 0
        self.failed_write_requests = 0
        self.total_query_requests = 0
        self.successful_query_requests = 0
        self.failed_query_requests = 0
        
        # Latency tracking (reservoir sampling if exceeding 50,000 to keep memory bound)
        self.write_latencies: List[float] = []
        self.query_latencies: List[float] = []
        self.max_latency_records = 50000
        
        # Sampled state for verification
        # interval_id -> latest expected record dict
        self.sample_states: Dict[str, Dict[str, Any]] = {}
        # surrogate_key -> record dict
        self.sample_surrogates: Dict[str, Dict[str, Any]] = {}

    def record_attempt(self) -> None:
        with self.lock:
            self.write_attempts += 1

    def record_write(
        self,
        batch_size: int,
        fresh: int,
        duplicates: int,
        revisions: int,
        deactivations: int,
        latency_ms: float,
        success: bool,
        samples: Optional[List[Dict[str, Any]]] = None,
    ):
        with self.lock:
            self.total_write_requests += 1
            if success:
                self.successful_write_requests += 1
                self.total_fresh_rows += fresh
                self.total_duplicate_rows += duplicates
                self.total_revision_rows += revisions
                self.total_deactivation_rows += deactivations
            else:
                self.failed_write_requests += 1

            if len(self.write_latencies) < self.max_latency_records:
                self.write_latencies.append(latency_ms)
            else:
                idx = np.random.randint(0, self.total_write_requests)
                if idx < self.max_latency_records:
                    self.write_latencies[idx] = latency_ms

            if success and samples:
                for rec in samples:
                    iid = rec["interval_id"]
                    sk = rec["surrogate_key"]
                    if len(self.sample_states) < self.sample_limit:
                        self.sample_states[iid] = rec
                        self.sample_surrogates[sk] = rec
                    elif iid in self.sample_states:
                        # Update latest state for this sampled interval
                        self.sample_states[iid] = rec
                        self.sample_surrogates[sk] = rec

    def record_query(self, latency_ms: float, success: bool):
        with self.lock:
            self.total_query_requests += 1
            if success:
                self.successful_query_requests += 1
            else:
                self.failed_query_requests += 1

            if len(self.query_latencies) < self.max_latency_records:
                self.query_latencies.append(latency_ms)
            else:
                idx = np.random.randint(0, self.total_query_requests)
                if idx < self.max_latency_records:
                    self.query_latencies[idx] = latency_ms

    def get_expected_metrics(self) -> Dict[str, Any]:
        with self.lock:
            # Fresh: one new active interval. Revision: one new active surrogate_key.
            # Deactivation: MoR-updates the previous surrogate_key to active=false (same PK, still one live row).
            # Live row count = fresh + revisions (deactivations do not add a PK).
            expected_total_rows = self.total_fresh_rows + self.total_revision_rows
            expected_active_rows = self.total_fresh_rows
            expected_inactive_rows = self.total_deactivation_rows
            
            return {
                "expected_total_rows": expected_total_rows,
                "expected_active_rows": expected_active_rows,
                "expected_inactive_rows": expected_inactive_rows,
                "total_fresh_rows": self.total_fresh_rows,
                "total_duplicate_rows": self.total_duplicate_rows,
                "total_revision_rows": self.total_revision_rows,
                "total_deactivation_rows": self.total_deactivation_rows,
                "total_write_requests": self.total_write_requests,
                "write_attempts": self.write_attempts,
                "successful_write_requests": self.successful_write_requests,
                "failed_write_requests": self.failed_write_requests,
                "total_query_requests": self.total_query_requests,
                "successful_query_requests": self.successful_query_requests,
                "failed_query_requests": self.failed_query_requests,
            }

    def get_latency_stats(self) -> Dict[str, Any]:
        with self.lock:
            def calc(arr):
                if not arr:
                    return {"p50": 0.0, "p90": 0.0, "p95": 0.0, "p99": 0.0, "max": 0.0, "avg": 0.0}
                a = np.array(arr)
                return {
                    "p50": float(np.percentile(a, 50)),
                    "p90": float(np.percentile(a, 90)),
                    "p95": float(np.percentile(a, 95)),
                    "p99": float(np.percentile(a, 99)),
                    "max": float(np.max(a)),
                    "avg": float(np.mean(a)),
                }
            return {
                "write": calc(self.write_latencies),
                "query": calc(self.query_latencies),
            }

    def get_sample_records(self) -> Dict[str, Dict[str, Any]]:
        with self.lock:
            return dict(self.sample_states)
