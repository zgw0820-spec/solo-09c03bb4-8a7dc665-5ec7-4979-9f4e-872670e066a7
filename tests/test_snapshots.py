"""Tests for layered delta snapshots, multi-snapshot compaction semantics,
legacy v1 volume compatibility and snapshot anomaly recovery."""
from __future__ import annotations

import base64
import hashlib
import json
import tempfile
import threading
import unittest
from pathlib import Path

from tests import _bootstrap  # noqa: F401
from artrepo.engine import Engine
from artrepo.fixtures import build_anomaly_sample
from artrepo.recovery import recover_repo
from artrepo.storage import SnapshotStore, atomic_write_json


def b64(body: bytes) -> str:
    return base64.b64encode(body).decode()


def dep(n: str, v: str = "1.0.0") -> dict:
    return {"name": n, "version": v}


class DeltaSnapshotTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / "repo"
        self.engine = Engine(self.root)

    def tearDown(self):
        self.engine.close()
        self.tmp.cleanup()

    def pub(self, name, version="1.0.0", body=b"body", deps=None, tx_id=None):
        return self.engine.submit_transaction({
            "tx_id": tx_id or f"tx-{name}-{version}",
            "publishes": [{
                "name": name, "version": version,
                "dependencies": [dep(n, v) for n, v in (deps or [])],
                "body_base64": b64(body if isinstance(body, bytes) else body.encode()),
            }],
            "withdraws": [],
        })

    def wd(self, name, version="1.0.0", tx_id=None):
        return self.engine.submit_transaction({
            "tx_id": tx_id or f"wd-{name}-{version}",
            "publishes": [],
            "withdraws": [{"name": name, "version": version}],
        })

    def test_new_snapshot_is_delta_and_does_not_copy_catalog(self):
        for i in range(40):
            self.pub(f"pkg-{i:03d}", body=f"body-{i}".encode(), tx_id=f"seed-{i}")
        base_snap = self.engine.create_snapshot("base")
        base_doc = json.loads(
            (self.root / "snapshots" / base_snap.id / "snapshot.json").read_text())
        self.assertEqual(base_doc["fmt"], "artrepo-snapshot/2")
        self.assertEqual(base_doc["changes"], [])
        layer_file = self.root / "snapshots" / ".layers" / base_doc["anchor"]["layer"]
        self.assertTrue(layer_file.exists())
        layer_bytes = layer_file.stat().st_size

        # One-package turnover with a retained snapshot per cycle.
        snaps = [base_snap]
        docs_after = []
        for i in range(8):
            self.pub(f"flip-{i}", body=f"flip-{i}".encode(), tx_id=f"add-{i}")
            s = self.engine.create_snapshot(f"c{i}")
            snaps.append(s)
            docs_after.append(
                (self.root / "snapshots" / s.id / "snapshot.json").stat().st_size)
            self.wd(f"flip-{i}", tx_id=f"del-{i}")

        # Every per-snapshot delta document is tiny (one changed record), while
        # the shared layer still holds the 40-package anchor.
        for size in docs_after:
            self.assertLess(size, 4096)
        self.assertEqual(layer_file.stat().st_size, layer_bytes)
        snap_meta_total = sum(
            p.stat().st_size for p in (self.root / "snapshots").rglob("*") if p.is_file())
        # 40-record layer + 9 small docs must stay far below a full-copy design.
        self.assertLess(snap_meta_total, layer_bytes + 9 * 4096 + 4096)

        # All snapshots still resolve their own revision view.
        for i, s in enumerate(snaps[1:]):
            res = self.engine.resolve_snapshot(s.id, f"flip-{i}", "1.0.0")
            self.assertEqual([p["name"] for p in res["order"]], [f"flip-{i}"])
        res = self.engine.resolve_snapshot(base_snap.id, "pkg-000", "1.0.0")
        self.assertEqual(res["package_count"], 1)
        # The materialised API manifest keeps the original full-catalog shape.
        manifest = snaps[1].manifest
        self.assertEqual(manifest["fmt"], "artrepo-snapshot/1")
        self.assertEqual(len(manifest["packages"]), 41)

    def test_ephemeral_added_and_removed_between_snapshots_reclaimed_by_compact(self):
        self.pub("stable", body=b"stable", tx_id="stable")
        s_a = self.engine.create_snapshot("A")
        ephemeral_body = b"EPHEMERAL-BYTES"
        ephemeral_sha = hashlib.sha256(ephemeral_body).hexdigest()
        self.pub("ephemeral", body=ephemeral_body, tx_id="eph-add")
        self.wd("ephemeral", tx_id="eph-del")
        s_b = self.engine.create_snapshot("B")

        comp = self.engine.compact()
        base_names = set()
        for line in (self.root / "index").glob("seg-base-*.idx"):
            for row in line.read_text().splitlines():
                obj = json.loads(row)
                if obj.get("type") == "package":
                    base_names.add((obj["record"]["name"], obj["record"]["version"]))
        self.assertIn(("stable", "1.0.0"), base_names)
        self.assertNotIn(("ephemeral", "1.0.0"), base_names)
        removed = {b["sha256"] for b in comp["gc"]["removed_blobs"]}
        self.assertIn(ephemeral_sha, removed)
        self.assertFalse((self.root / "packages" / ephemeral_sha[:2] / ephemeral_sha).exists())
        # Neither open snapshot ever saw the ephemeral record.
        for s in (s_a, s_b):
            with self.assertRaises(Exception):
                self.engine.snapshot_record(s.id, "ephemeral", "1.0.0")

    def test_pinned_removed_package_survives_compact_restart_recovery_then_reclaims(self):
        old_body = b"PINNED-OLD-BYTES" * 8
        old_sha = hashlib.sha256(old_body).hexdigest()
        self.pub("oldpkg", body=old_body, deps=[], tx_id="old")
        snap = self.engine.create_snapshot("pin-old")
        sid = snap.id

        # Cutover: publish replacement, withdraw the pinned package.
        self.pub("newpkg", body=b"NEW-BYTES", tx_id="new")
        self.wd("oldpkg", tx_id="cut")

        comp = self.engine.compact()
        self.assertNotIn(old_sha, {b["sha256"] for b in comp["gc"]["removed_blobs"]})
        blob = self.root / "packages" / old_sha[:2] / old_sha
        self.assertTrue(blob.exists())
        rec = self.engine.snapshot_record(sid, "oldpkg", "1.0.0")
        self.assertEqual(self.engine.blob_path_for(rec).read_bytes(), old_body)

        # Restart from disk.
        self.engine.close()
        engine2 = Engine(self.root)
        try:
            rec = engine2.snapshot_record(sid, "oldpkg", "1.0.0")
            self.assertEqual(engine2.blob_path_for(rec).read_bytes(), old_body)
            res = engine2.resolve_snapshot(sid, "oldpkg", "1.0.0")
            self.assertEqual([p["name"] for p in res["order"]], ["oldpkg"])
            # Live recovery must keep the pinned view and bytes.
            rep = engine2.recover_live()
            self.assertIn(sid, rep["snapshots_pinned"])
            rec = engine2.snapshot_record(sid, "oldpkg", "1.0.0")
            self.assertEqual(engine2.blob_path_for(rec).read_bytes(), old_body)
            # Close + compact reclaims the pinned exclusive blob and layer.
            engine2.close_snapshot(sid)
            comp2 = engine2.compact()
            self.assertIn(old_sha, {b["sha256"] for b in comp2["gc"]["removed_blobs"]})
            self.assertFalse(blob.exists())
            self.assertEqual(list((self.root / "snapshots" / ".layers").glob("layer-*.idx")), [])
        finally:
            engine2.close()

    def test_legacy_v1_full_manifest_snapshot_still_works(self):
        body = b"LEGACY-VOLUME-BYTES"
        sha = hashlib.sha256(body).hexdigest()
        self.pub("legacypkg", body=body, tx_id="leg")
        # Simulate a snapshot written by the original v1 implementation.
        records = self.engine.state.active_records()
        sid = "snap-000001-legacy01"
        store = SnapshotStore(self.engine.paths)
        store.create(sid, 1, records, "old-volume")
        # Reopen the engine: recovery + reload must adopt the v1 snapshot.
        self.engine.close()
        engine2 = Engine(self.root)
        try:
            view = engine2.get_snapshot(sid)
            self.assertEqual(view.descriptor()["storage"], "full")
            rec = engine2.snapshot_record(sid, "legacypkg", "1.0.0")
            self.assertEqual(engine2.blob_path_for(rec).read_bytes(), body)
            comp = engine2.compact()
            self.assertNotIn(sha, {b["sha256"] for b in comp["gc"]["removed_blobs"]})
        finally:
            engine2.close()

        # Standalone repeated recovery with the legacy snapshot present.
        r1 = recover_repo(self.root)
        r2 = recover_repo(self.root)
        self.assertEqual(r1.report.revision, r2.report.revision, 1)
        self.assertIn(sid, r1.report.snapshots_pinned)
        engine3 = Engine(self.root)
        try:
            rec = engine3.snapshot_record(sid, "legacypkg", "1.0.0")
            self.assertEqual(engine3.blob_path_for(rec).read_bytes(), body)
            res = engine3.resolve_snapshot(sid, "legacypkg", "1.0.0")
            self.assertEqual([p["name"] for p in res["order"]], ["legacypkg"])
        finally:
            engine3.close()

    def test_concurrent_snapshot_reads_commits_and_compactions(self):
        for i in range(20):
            self.pub(f"base-{i}", body=f"b{i}".encode(), tx_id=f"base-{i}")
        sids = [self.engine.create_snapshot(f"s{i}").id for i in range(5)]
        errors: list[Exception] = []
        stop = threading.Event()

        def churn(t):
            try:
                for i in range(10):
                    self.pub(f"tick{t}", f"1.0.{i}", f"tick-{t}-{i}".encode(), tx_id=f"c{t}-{i}")
                    if i:
                        self.wd(f"tick{t}", f"1.0.{i - 1}", tx_id=f"w{t}-{i}")
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        def compact():
            while not stop.is_set():
                try:
                    self.engine.compact()
                except Exception as exc:  # noqa: BLE001
                    errors.append(exc)
                stop.wait(0.01)

        def readers():
            try:
                for _ in range(60):
                    sid = sids[threading.get_ident() % len(sids)]
                    r = self.engine.resolve_snapshot(sid, "base-0", "1.0.0")
                    assert r["package_count"] == 1
                    self.engine.snapshot_record(sid, "base-1", "1.0.0")
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=churn, args=(t,)) for t in range(3)]
        ct = threading.Thread(target=compact)
        rt = [threading.Thread(target=readers) for _ in range(6)]
        for t in threads:
            t.start()
        ct.start()
        for t in rt:
            t.start()
        for t in threads:
            t.join()
        for t in rt:
            t.join()
        stop.set()
        ct.join(timeout=10)
        self.assertEqual(errors, [])
        for sid in sids:
            r = self.engine.resolve_snapshot(sid, "base-0", "1.0.0")
            self.assertEqual([p["name"] for p in r["order"]], ["base-0"])


    def test_restart_and_recovery_with_64_retained_delta_snapshots(self):
        n_base = 50
        k = 64
        for i in range(n_base):
            self.pub(f"base-{i:03d}", body=f"base{i}".encode(), tx_id=f"seed-{i}")
        sids = []
        for i in range(k):
            self.pub(f"flip-{i:02d}", body=f"flip{i}".encode(), tx_id=f"add-{i}")
            sids.append(self.engine.create_snapshot(label=f"c{i}").id)
            self.wd(f"flip-{i:02d}", tx_id=f"del-{i}")
        # All 64 snapshots share the single base anchor layer.
        layers = list((self.root / "snapshots" / ".layers").glob("layer-*.idx"))
        self.assertEqual(len(layers), 1)

        self.engine.close()
        engine2 = Engine(self.root)
        try:
            self.assertEqual(len(engine2.list_snapshots()), k)
            for i, sid in enumerate(sids):
                res = engine2.resolve_snapshot(sid, f"flip-{i:02d}", "1.0.0")
                self.assertEqual([p["name"] for p in res["order"]], [f"flip-{i:02d}"])
                rec = engine2.snapshot_record(sid, "base-000", "1.0.0")
                self.assertEqual(engine2.blob_path_for(rec).read_bytes(), b"base0")
            rep = engine2.recover_live()
            self.assertEqual(len(rep["snapshots_pinned"]), k)
            for i, sid in enumerate(sids):
                rec = engine2.snapshot_record(sid, f"flip-{i:02d}", "1.0.0")
                self.assertEqual(engine2.blob_path_for(rec).read_bytes(), f"flip{i}".encode())
        finally:
            engine2.close()


class SnapshotAnomalyRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / "sample"
        self.manifest = build_anomaly_sample(self.root)

    def tearDown(self):
        self.tmp.cleanup()

    def test_half_written_snapshots_purged_good_ones_stable_across_runs(self):
        rep1 = recover_repo(self.root).report.to_dict()
        good_v1 = "snap-000004-legacy01"
        good_v2 = "snap-000004-v2good02"
        half = self.root / "snapshots" / "snap-000005-halfwrite"
        tmp_only = self.root / "snapshots" / "snap-000006-tmponly"
        bad = self.root / "snapshots" / "snap-000007-badsnap"
        bad_layer = self.root / "snapshots" / ".layers" / "layer-000007-badlayer.idx"
        self.assertFalse(half.exists())
        self.assertFalse(tmp_only.exists())
        self.assertFalse(bad.exists())
        self.assertFalse(bad_layer.exists())
        self.assertTrue((self.root / "snapshots" / good_v1 / "manifest.json").exists())
        self.assertTrue((self.root / "snapshots" / good_v2 / "snapshot.json").exists())
        self.assertIn(good_v1, rep1["snapshots_pinned"])
        self.assertIn(good_v2, rep1["snapshots_pinned"])
        self.assertTrue(any(s["snapshot_id"] in (
            "snap-000005-halfwrite", "snap-000006-tmponly", "snap-000007-badsnap")
            for s in rep1.get("invalid_snapshots", [])))

        # Repeated recovery: revision and snapshot parsing/bytes unchanged.
        r2 = recover_repo(self.root)
        rep2 = r2.report.to_dict()
        self.assertEqual(rep1["revision"], 4)
        self.assertEqual(rep2["revision"], rep1["revision"])
        self.assertEqual(sorted(rep2["snapshots_pinned"]),
                         sorted(rep1["snapshots_pinned"]))
        self.assertEqual(rep2.get("invalid_snapshots", []), [])

        engine = Engine(self.root)
        try:
            for sid, root_pkg in ((good_v1, "app"), (good_v2, "app")):
                res = engine.resolve_snapshot(sid, root_pkg, "1.0.0")
                self.assertEqual(
                    [(p["name"], p["version"]) for p in res["order"]],
                    [("base", "1.0.0"), ("util", "1.0.0"), ("app", "1.0.0")])
                rec = engine.snapshot_record(sid, "tool", "2.0.0")
                body = engine.blob_path_for(rec).read_bytes()
                self.assertEqual(hashlib.sha256(body).hexdigest(), rec.sha256)
        finally:
            engine.close()


if __name__ == "__main__":
    unittest.main()
