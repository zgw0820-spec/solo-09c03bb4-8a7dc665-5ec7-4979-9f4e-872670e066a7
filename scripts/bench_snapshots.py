#!/usr/bin/env python3
"""Snapshot storage / resolution SLO benchmark for artrepo.

Reproduces the optimisation acceptance scenario from the task:

  * seed ``--packages`` (default 2000) valid packages;
  * run ``--cycles`` (default 64) single-package add -> snapshot (retained)
    -> withdraw turns;
  * measure metadata bytes on disk excluding package bodies and the WAL
    quarantine directory (budget 8 MiB);
  * measure resident-RSS increment across the snapshot phase (budget 48 MiB);
  * time the 64 snapshot builds plus ``--resolves`` (default 200) cross
    snapshot package queries / dependency resolutions dispatched with
    ``--threads`` (default 8) worker threads (budget 6 s for the combined
    window).

The default seeding commits ``--seed-batch`` packages per transaction to keep
the harness quick on slow-fsync filesystems; snapshot behaviour is identical
because every package is an independent valid coordinate.  Pass
``--seed-batch 1`` for the literal one-transaction-per-package shape.

Run:  python3 scripts/bench_snapshots.py
Exit code 0 only when every SLO holds.
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import shutil
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

METADATA_BUDGET = 8 * 1024 * 1024
RSS_BUDGET_KB = 48 * 1024
WINDOW_BUDGET_S = 6.0


def b64(body: bytes) -> str:
    return base64.b64encode(body).decode("ascii")


def rss_kb() -> int:
    for line in Path("/proc/self/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1])
    return 0


def metadata_bytes(root: Path) -> int:
    """Sum all on-disk metadata except content-addressed package bodies and
    isolated WAL quarantine logs."""
    total = 0
    for p in root.rglob("*"):
        if not p.is_file():
            continue
        rel = p.relative_to(root)
        if rel.parts[0] == "packages":
            continue
        if rel.parts[0] == "wal" and len(rel.parts) > 1 and rel.parts[1] == "quarantine":
            continue
        total += p.stat().st_size
    return total


def run(args: argparse.Namespace) -> int:
    from artrepo.engine import Engine

    tmp = Path(tempfile.mkdtemp(prefix="artrepo-bench-"))
    root = tmp / "repo"
    print(f"benchmark workspace: {root}")
    engine = Engine(root)
    try:
        t0 = time.perf_counter()
        seeded = 0
        while seeded < args.packages:
            end = min(seeded + args.seed_batch, args.packages)
            publishes = [
                {
                    "name": f"pkg-{i:04d}", "version": "1.0.0",
                    "dependencies": [],
                    "body_base64": b64(f"base-body-{i:04d}-".encode() * 2),
                }
                for i in range(seeded, end)
            ]
            engine.submit_transaction(
                {"tx_id": f"seed-batch-{seeded}", "publishes": publishes, "withdraws": []})
            seeded = end
        seed_dt = time.perf_counter() - t0
        print(f"seeded {args.packages} packages in {seed_dt:.2f}s "
              f"(batch={args.seed_batch}, revision={engine.state.rev})")

        rss_before = rss_kb()
        meta_before = metadata_bytes(root)

        sids: list[str] = []
        churn_tx_s = 0.0
        build_s = 0.0
        for i in range(args.cycles):
            body = f"flip-body-{i:04d}-".encode() * 2
            t = time.perf_counter()
            engine.submit_transaction({
                "tx_id": f"flip-add-{i}",
                "publishes": [{
                    "name": f"flip-{i:02d}", "version": "1.0.0",
                    "dependencies": [], "body_base64": b64(body),
                }],
                "withdraws": [],
            })
            churn_tx_s += time.perf_counter() - t

            t = time.perf_counter()
            snap = engine.create_snapshot(label=f"cycle-{i}")
            build_s += time.perf_counter() - t
            sids.append(snap.id)

            t = time.perf_counter()
            engine.submit_transaction({
                "tx_id": f"flip-del-{i}", "publishes": [],
                "withdraws": [{"name": f"flip-{i:02d}", "version": "1.0.0"}],
            })
            churn_tx_s += time.perf_counter() - t

        rss_after = rss_kb()
        meta_after = metadata_bytes(root)
        rss_delta_kb = rss_after - rss_before
        meta_delta = meta_after - meta_before

        # Correctness spot checks across first/middle/last retained snapshots.
        for i in (0, args.cycles // 2, args.cycles - 1):
            res = engine.resolve_snapshot(sids[i], f"flip-{i:02d}", "1.0.0")
            if [p["name"] for p in res["order"]] != [f"flip-{i:02d}"]:
                raise AssertionError(f"snapshot {sids[i]} returned wrong closure: {res}")
            engine.snapshot_record(sids[i], "pkg-0000", "1.0.0")

        errors: list[tuple[int, str]] = []
        per_thread = args.resolves // args.threads

        def worker(w: int) -> None:
            try:
                for j in range(per_thread):
                    idx = (w * 7 + j * 13) % args.cycles
                    sid = sids[idx]
                    if j % 4 == 0:
                        res = engine.resolve_snapshot(sid, f"flip-{idx:02d}", "1.0.0")
                        assert res["package_count"] == 1
                    else:
                        pi = (w * 100 + j * 37) % args.packages
                        res = engine.resolve_snapshot(sid, f"pkg-{pi:04d}", "1.0.0")
                        assert res["package_count"] == 1
                        engine.snapshot_record(sid, f"pkg-{pi:04d}", "1.0.0")
            except Exception as exc:  # noqa: BLE001
                errors.append((w, repr(exc)))

        t0 = time.perf_counter()
        threads = [threading.Thread(target=worker, args=(w,), daemon=True)
                   for w in range(args.threads)]
        for th in threads:
            th.start()
        for th in threads:
            th.join()
        resolve_s = time.perf_counter() - t0

        window_s = build_s + resolve_s
        snap_tree = sum(p.stat().st_size
                        for p in (root / "snapshots").rglob("*") if p.is_file())
        report = {
            "packages": args.packages,
            "snapshots_retained": args.cycles,
            "metadata_bytes_total": meta_after,
            "metadata_mib": round(meta_after / 1024 / 1024, 3),
            "metadata_phase_delta_kib": round(meta_delta / 1024, 1),
            "snapshots_tree_kib": round(snap_tree / 1024, 1),
            "rss_delta_mib": round(rss_delta_kb / 1024, 2),
            "snapshot_build_s": round(build_s, 3),
            "churn_transactions_s": round(churn_tx_s, 3),
            "resolve_s": round(resolve_s, 3),
            "spec_window_s": round(window_s, 3),
            "requests": args.resolves,
            "threads": args.threads,
            "errors": len(errors),
        }
        print(json.dumps(report, indent=2, sort_keys=True))
        if errors:
            print("worker errors:", errors[:3])

        checks = {
            "metadata <= 8 MiB": meta_after <= METADATA_BUDGET,
            "RSS increment <= 48 MiB": rss_delta_kb <= RSS_BUDGET_KB,
            "build+resolve window <= 6 s": window_s <= WINDOW_BUDGET_S,
            "all resolves correct": not errors,
        }
        for name, ok in checks.items():
            print(f"  [{'PASS' if ok else 'FAIL'}] {name}")
        return 0 if all(checks.values()) else 1
    finally:
        engine.close()
        shutil.rmtree(tmp, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__,
                               formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--packages", type=int, default=2000)
    p.add_argument("--cycles", type=int, default=64)
    p.add_argument("--resolves", type=int, default=200)
    p.add_argument("--threads", type=int, default=8)
    p.add_argument("--seed-batch", type=int, default=200,
                   help="publishes per seeding transaction (use 1 for one tx/package)")
    args = p.parse_args(argv)
    if args.resolves % args.threads != 0:
        p.error("--resolves must be divisible by --threads")
    return run(args)


if __name__ == "__main__":
    raise SystemExit(main())
