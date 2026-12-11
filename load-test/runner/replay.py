"""Status-aware retry classification for the managed ingest contract.

The soak calls `write_action` for each HTTP response. A definite catalog conflict
or a pre-admission buffer_full may be retried. duplicate_key and binding_changed
are terminal. Legacy 409s, commit_unknown, and lost responses are never replayed.
"""

from __future__ import annotations

import json

RETRYABLE = {(409, "conflict"), (429, "buffer_full")}
NOT_COMMITTED = {(503, "drain_aborted"), (503, "draining"), (504, "flush_not_committed")}


def error_code(body: str) -> str | None:
    """JSON `error` field, or None when the body is not that object."""
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        return None
    if not isinstance(payload, dict):
        return None
    code = payload.get("error")
    return code if isinstance(code, str) else None


def write_action(status: int, body: str, managed: bool = False) -> str:
    """Classify a write response. Only an opted-in, exact pair permits replay."""
    if 200 <= status < 300:
        return "ok"
    code = error_code(body)
    if managed and (status, code) in RETRYABLE:
        return "retry"
    if code == "commit_unknown" or (not managed and status == 409):
        return "unknown"
    if (managed and (status, code) in NOT_COMMITTED) or (400 <= status < 500 and status != 408):
        return "terminal"
    return "unknown"  # proxy failure, timeout, or unexpected status


def accepted_batch(applied: object, superseded: object, submitted: int) -> bool:
    """Require every submitted MoR row to win when the ring reports applied/superseded.

    Legacy responses omit those fields (`None`, `None`) and are accepted as-is.
    """
    if applied is None and superseded is None:
        return True
    return type(applied) is int and type(superseded) is int and applied == submitted and superseded == 0
