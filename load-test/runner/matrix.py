"""Host-side helpers for load-test/run-matrix.sh. Same checks the shell used to inline."""

from __future__ import annotations

import argparse
import datetime
import json
import os
import sys
import urllib.request

import yaml


def write_status(path: str, cfg: str, phase: str) -> None:
    payload = {
        "updated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "config": cfg,
        "phase": phase,
    }
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, indent=2)
        fh.write("\n")


def latest_write_run(root: str, customers: int, duration: str) -> str:
    best = None
    if os.path.isdir(root):
        for name in os.listdir(root):
            path = os.path.join(root, name, "run.json")
            if not os.path.isfile(path):
                continue
            try:
                data = json.load(open(path, encoding="utf-8"))
            except Exception:
                continue
            cfg = data.get("config") or {}
            if data.get("verdict") != "PASSED":
                continue
            if int(cfg.get("simulated_customers") or 0) != customers:
                continue
            if str(cfg.get("duration_str") or "") != duration:
                continue
            ended = data.get("ended_at") or ""
            if best is None or ended > best[0]:
                best = (ended, path)
    return best[1] if best else ""


LAYOUT_MAX_DELAY_SEC = 15 * 60


def _parse_time(value: str) -> datetime.datetime | None:
    if not value:
        return None
    text = value.replace("Z", "+00:00")
    try:
        parsed = datetime.datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=datetime.timezone.utc)
    return parsed


def layout_is_post_write(layout_path: str, write_ended_at: str, max_delay_sec: int = LAYOUT_MAX_DELAY_SEC) -> bool:
    if not os.path.isfile(layout_path):
        return False
    try:
        layout = json.load(open(layout_path, encoding="utf-8"))
    except Exception:
        return False
    dumped = _parse_time(str(layout.get("dumped_at") or ""))
    ended = _parse_time(write_ended_at)
    if dumped is None or ended is None:
        return False
    delay = (dumped - ended).total_seconds()
    return 0 <= delay <= max_delay_sec


def write_ended_at(root: str, customers: int, duration: str) -> str:
    path = latest_write_run(root, customers, duration)
    if not path:
        return ""
    try:
        data = json.load(open(path, encoding="utf-8"))
    except Exception:
        return ""
    return str(data.get("ended_at") or "")


def query_complete(path: str) -> bool:
    if not os.path.isfile(path):
        return False
    data = json.load(open(path, encoding="utf-8"))
    return (
        float(data.get("duration_sec") or 0) >= 1700
        and int(data.get("fail") or 0) == 0
        and bool((data.get("cross_validation") or {}).get("pass"))
    )


def live_table_matches(cfg: str, yaml_path: str) -> None:
    spec = yaml.safe_load(open(yaml_path, encoding="utf-8"))
    want_indexes = {idx["name"] for idx in spec.get("indexes") or []}
    want_props = {
        k: str(v)
        for k, v in ((spec.get("table") or {}).get("properties") or {}).items()
        if str(k).startswith("ext.sidecar.")
    }
    url = "http://127.0.0.1:18088/v1/tables/metering/meter_readings/properties"
    req = urllib.request.Request(url, headers={"Authorization": "Bearer admin-token-loadtest-999"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            payload = json.load(resp)
    except Exception as exc:
        print(f"live table probe failed: {exc}", file=sys.stderr)
        raise SystemExit(1)
    props = payload.get("properties") or payload
    got_indexes = {k.split(".", 2)[-1] for k in props if str(k).startswith("ext.index.")}
    got_props = {k: str(props[k]) for k in props if str(k).startswith("ext.sidecar.")}
    if got_indexes != want_indexes:
        print(f"index mismatch live={sorted(got_indexes)} want={sorted(want_indexes)}", file=sys.stderr)
        raise SystemExit(1)
    for key, value in want_props.items():
        if got_props.get(key) != value:
            print(f"sidecar mismatch {key}: live={got_props.get(key)} want={value}", file=sys.stderr)
            raise SystemExit(1)
    for key in ("ext.sidecar.index-data", "ext.sidecar.xray", "ext.sidecar.statistics"):
        if key not in want_props and got_props.get(key) in ("true", "True", "1"):
            print(f"unexpected live sidecar {key}={got_props.get(key)}", file=sys.stderr)
            raise SystemExit(1)
    print(f"live table matches {cfg}")


def dump_sidecars(filer: str, listing_path: str, sidecar_path: str) -> None:
    paths = ["/buckets/warehouse"]
    files = []
    while paths:
        path = paths.pop()
        req = urllib.request.Request(filer + path + "/?limit=10000", headers={"Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=60) as resp:
            payload = json.load(resp)
        for entry in payload.get("Entries") or []:
            full = entry.get("FullPath") or ""
            name = full.rsplit("/", 1)[-1]
            is_dir = bool(entry.get("IsDirectory"))
            if not is_dir and "." not in name:
                # Filer directories sometimes omit IsDirectory; probe by listing.
                try:
                    probe = urllib.request.Request(filer + full + "/?limit=1", headers={"Accept": "application/json"})
                    with urllib.request.urlopen(probe, timeout=30) as resp:
                        nested = json.load(resp)
                    if nested.get("Entries") is not None and not name.endswith(
                        (".json", ".avro", ".parquet", ".puffin", ".sidecar")
                    ):
                        is_dir = True
                except Exception:
                    is_dir = False
            if is_dir:
                paths.append(full)
            else:
                files.append(full)
    files.sort()
    with open(listing_path, "w", encoding="utf-8") as fh:
        fh.write("\n".join(files) + ("\n" if files else ""))
    sidecars = [p for p in files if p.endswith(".sidecar")]
    with open(sidecar_path, "w", encoding="utf-8") as fh:
        fh.write("\n".join(sidecars) + ("\n" if sidecars else ""))
    print(f"listed {len(files)} objects, {len(sidecars)} sidecars")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("write-status")
    p.add_argument("path")
    p.add_argument("cfg")
    p.add_argument("phase")

    p = sub.add_parser("latest-write-run")
    p.add_argument("root")
    p.add_argument("customers", type=int)
    p.add_argument("duration")

    p = sub.add_parser("query-complete")
    p.add_argument("path")

    p = sub.add_parser("write-ended-at")
    p.add_argument("root")
    p.add_argument("customers", type=int)
    p.add_argument("duration")

    p = sub.add_parser("layout-post-write")
    p.add_argument("layout_path")
    p.add_argument("write_ended_at")

    p = sub.add_parser("live-table-matches")
    p.add_argument("cfg")
    p.add_argument("yaml_path")

    p = sub.add_parser("dump-sidecars")
    p.add_argument("filer")
    p.add_argument("listing_path")
    p.add_argument("sidecar_path")

    args = parser.parse_args(argv)
    if args.cmd == "write-status":
        write_status(args.path, args.cfg, args.phase)
        return 0
    if args.cmd == "latest-write-run":
        print(latest_write_run(args.root, args.customers, args.duration))
        return 0
    if args.cmd == "query-complete":
        return 0 if query_complete(args.path) else 1
    if args.cmd == "write-ended-at":
        print(write_ended_at(args.root, args.customers, args.duration))
        return 0
    if args.cmd == "layout-post-write":
        return 0 if layout_is_post_write(args.layout_path, args.write_ended_at) else 1
    if args.cmd == "live-table-matches":
        live_table_matches(args.cfg, args.yaml_path)
        return 0
    dump_sidecars(args.filer, args.listing_path, args.sidecar_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
