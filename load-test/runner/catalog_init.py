"""Decide whether catalog init creates a table or leaves the one that is already there."""

from __future__ import annotations

from typing import Any


def format_version_of(document: dict[str, Any]) -> int | None:
    """Iceberg REST returns `metadata.format-version`. A bare metadata object is accepted too."""
    meta = document.get("metadata") if isinstance(document.get("metadata"), dict) else document
    version = meta.get("format-version")
    if version is None:
        return None
    return int(version)


def snapshot_count(document: dict[str, Any]) -> int:
    meta = document.get("metadata") if isinstance(document.get("metadata"), dict) else document
    snaps = meta.get("snapshots") or []
    return len(snaps)


def init_action(document: dict[str, Any] | None) -> str:
    """`create` when the table is absent. `leave` when it exists.

    A table that already has a v2 snapshot is not upgraded. Format v3 is irreversible,
    and init does not change the format of any existing table.
    """
    if document is None:
        return "create"
    return "leave"
