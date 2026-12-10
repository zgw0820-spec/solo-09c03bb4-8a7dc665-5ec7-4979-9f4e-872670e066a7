"""Layered, copy-on-write read-only snapshots.

The original snapshot format (``artrepo-snapshot/1``) stored a complete
``manifest.json`` with every active package per snapshot: creating a snapshot
cost O(number of packages) disk and memory, and every resolve re-parsed the
whole catalog.

The v2 format (``artrepo-snapshot/2``) separates the immutable shared catalog
anchor from the per-snapshot delta::

    snapshots/<sid>/snapshot.json          # small delta document (atomic)
    snapshots/.layers/layer-<rev>-<nonce>.idx
                                           # full catalog anchor, shared by
                                           # every snapshot whose delta is
                                           # computed against it (JSONL)

A v2 snapshot document contains only the catalog difference between its
anchor revision and the snapshot revision (``put`` records for changed
coordinates and ``delete`` markers for withdrawn ones).  Unchanged packages
live once in the shared layer and are referenced by all snapshots.  Resolves
traverse a tiny :class:`OverlayGraph` over the immutable layer graph, so a
single-package query costs O(closure size), never O(total catalog).

Legacy v1 volumes (``snapshots/<sid>/manifest.json`` with a full package
list) are loaded as self-contained full views and keep working forever.
"""
from __future__ import annotations

import json
import re
import secrets
import shutil
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Mapping

from . import SNAPSHOT_FORMAT, SNAPSHOT_FORMAT_V2, SNAPSHOT_LAYER_FORMAT
from .model import Coord, NotFound, PackageRecord, valid_coord
from .storage import atomic_write_bytes, read_json

LAYERS_DIRNAME = ".layers"
SNAP_DOC_NAME = "snapshot.json"
LEGACY_MANIFEST_NAME = "manifest.json"

# A snapshot delta larger than this many changed coordinates triggers a fresh
# full anchor layer at the snapshot revision.  In the target workload each
# small turnover changes one coordinate, so this never fires; it only keeps
# deltas bounded for pathological long anchor reuse.
MAX_DELTA_CHANGES = 256

_SID_PREFIX = "snap-"
_LAYER_NAME_RE = re.compile(r"^layer-\d+-[0-9a-f]{8}\.idx$")


def utc_now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def jsonl_line(record: dict[str, Any]) -> bytes:
    return (json.dumps(record, sort_keys=True, separators=(",", ":"),
                       ensure_ascii=False) + "\n").encode("utf-8")


def valid_revision(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("revision must be an integer")
    if value < 0 or value > 10**9:
        raise ValueError(f"revision out of range: {value}")
    return value


def validate_snapshot_id(sid: Any) -> str:
    """Validate a snapshot id used as a path segment (no traversal).

    Raises :class:`NotFound` (HTTP 404) for anything that is not a real
    ``snap-...`` id, matching the unknown-snapshot API surface.
    """
    if not isinstance(sid, str) or not sid.startswith(_SID_PREFIX):
        raise NotFound(f"snapshot {sid!r} does not exist or was closed")
    if "/" in sid or "\\" in sid or ".." in sid or "\x00" in sid:
        raise NotFound(f"snapshot {sid!r} does not exist or was closed")
    if len(sid) > 128:
        raise NotFound(f"snapshot {sid!r} does not exist or was closed")
    return sid


def _safe_layer_name(name: Any) -> str:
    if not isinstance(name, str) or not _LAYER_NAME_RE.match(name):
        raise ValueError(f"invalid anchor layer name: {name!r}")
    return name


# ---------------------------------------------------------------------------
# Overlay mapping
# ---------------------------------------------------------------------------

_MISSING = object()


class OverlayGraph:
    """Read-only coord -> record mapping with a tiny overlay over a base graph.

    The base (a shared anchor layer or a legacy manifest graph) and the
    overlay are immutable after publication, so concurrent resolves are
    safe without taking the engine lock.  It implements the small mapping
    protocol used by :func:`artrepo.model.transitive_closure` (``in`` and
    ``[]``); it deliberately does not materialise a merged catalog.
    """

    __slots__ = ("base", "overlay")

    def __init__(
        self,
        base: Mapping[Coord, PackageRecord],
        overlay: Mapping[Coord, PackageRecord | None],
    ) -> None:
        self.base = base
        self.overlay = overlay

    def __contains__(self, c: object) -> bool:
        ov = self.overlay.get(c, _MISSING)  # type: ignore[arg-type]
        if ov is not _MISSING:
            return ov is not None
        return c in self.base

    def __getitem__(self, c: Coord) -> PackageRecord:
        ov = self.overlay.get(c, _MISSING)
        if ov is not _MISSING:
            if ov is None:
                raise KeyError(c)
            return ov
        return self.base[c]

    def get(self, c: Coord, default: Any = None) -> Any:
        try:
            return self[c]
        except KeyError:
            return default


# ---------------------------------------------------------------------------
# Shared full-catalog anchor layers
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SnapshotLayer:
    path: Path
    name: str
    layer_id: str
    rev: int
    graph: dict[Coord, PackageRecord] = field(default_factory=dict)

    def bytes_size(self) -> int:
        try:
            return self.path.stat().st_size
        except OSError:
            return 0


class LayerStore:
    """Read/write shared immutable catalog anchor layers."""

    def __init__(self, paths: Any) -> None:
        self.paths = paths
        self.dir: Path = paths.snapshot_layers_dir
        self.dir.mkdir(parents=True, exist_ok=True)

    def write(
        self,
        rev: int,
        records: Iterable[PackageRecord],
        *,
        nonce: str | None = None,
        now: str | None = None,
    ) -> SnapshotLayer:
        rev = int(rev)
        nonce = nonce or secrets.token_hex(4)
        name = f"layer-{rev:06d}-{nonce}.idx"
        path = self.dir / name
        ordered = sorted(records, key=lambda r: r.coord)
        meta = {
            "fmt": SNAPSHOT_LAYER_FORMAT,
            "type": "layer-meta",
            "layer_id": path.stem,
            "rev": rev,
            "created_at": now or utc_now(),
            "package_count": len(ordered),
        }
        chunks = [jsonl_line(meta)]
        for rec in ordered:
            chunks.append(jsonl_line({
                "fmt": SNAPSHOT_LAYER_FORMAT,
                "type": "package",
                "rev": rev,
                "record": rec.to_dict(),
            }))
        atomic_write_bytes(path, b"".join(chunks), tmp_prefix=".layer.tmp")
        # Reuse the live record objects: the layer graph is immutable and the
        # PackageRecord instances are frozen, so no second O(N) copy is needed
        # in the running process.
        graph = {r.coord: r for r in ordered}
        return SnapshotLayer(path=path, name=name, layer_id=path.stem,
                             rev=rev, graph=graph)

    def load(self, path: str | Path) -> SnapshotLayer:
        path = Path(path)
        raw = path.read_bytes()
        lines = raw.splitlines()
        if not lines:
            raise ValueError("empty layer file")
        meta = json.loads(lines[0].decode("utf-8"))
        if not isinstance(meta, dict) or meta.get("type") != "layer-meta":
            raise ValueError("layer missing base-meta line")
        if meta.get("fmt") != SNAPSHOT_LAYER_FORMAT:
            raise ValueError(f"unsupported layer format: {meta.get('fmt')!r}")
        rev = valid_revision(meta.get("rev"))
        graph: dict[Coord, PackageRecord] = {}
        for line in lines[1:]:
            if not line.strip():
                continue
            obj = json.loads(line.decode("utf-8"))
            if not isinstance(obj, dict) or obj.get("type") != "package":
                continue
            rec = PackageRecord.from_dict(obj.get("record"))
            if rec.coord in graph:
                raise ValueError(f"duplicate coordinate in layer: {rec.coord}")
            graph[rec.coord] = rec
        expected = meta.get("package_count")
        if expected is not None and int(expected) != len(graph):
            raise ValueError(
                f"layer package_count mismatch: meta={expected} records={len(graph)}"
            )
        return SnapshotLayer(path=path, name=path.name, layer_id=path.stem,
                             rev=rev, graph=graph)

    def list_paths(self) -> list[Path]:
        if not self.dir.exists():
            return []
        return sorted(p for p in self.dir.glob("layer-*.idx") if p.is_file())

    def delete(self, layer: SnapshotLayer) -> None:
        try:
            layer.path.unlink()
        except FileNotFoundError:
            pass


# ---------------------------------------------------------------------------
# Delta computation / application
# ---------------------------------------------------------------------------


def catalog_changes(
    anchor_graph: Mapping[Coord, PackageRecord],
    current_records: Iterable[PackageRecord],
) -> tuple[list[dict[str, Any]], dict[Coord, PackageRecord | None]]:
    """Return (serialized changes, in-memory overlay) from anchor -> current.

    A change is emitted per coordinate whose final record differs (put) or
    that disappeared (delete).  Endpoint catalogs are compared, so packages
    added and removed between the anchor and the target never appear.
    """
    current = {r.coord: r for r in current_records}
    changes: list[dict[str, Any]] = []
    overlay: dict[Coord, PackageRecord | None] = {}

    for c in sorted(current):
        rec = current[c]
        old = anchor_graph.get(c)
        if old != rec:  # frozen dataclass equality covers deps/checksum
            overlay[c] = rec
            changes.append({"op": "put", "record": rec.to_dict()})

    for c in sorted(anchor_graph):
        if c not in current:
            overlay[c] = None
            changes.append({"op": "delete", "name": c[0], "version": c[1]})

    return changes, overlay


def apply_changes(
    changes: Iterable[dict[str, Any]],
    base_graph: Mapping[Coord, PackageRecord],
) -> dict[Coord, PackageRecord | None]:
    """Apply serialized delta changes to an anchor graph."""
    overlay: dict[Coord, PackageRecord | None] = {}
    for ch in changes:
        if not isinstance(ch, dict):
            raise ValueError("delta change must be an object")
        op = ch.get("op")
        if op == "put":
            rec = PackageRecord.from_dict(ch.get("record"))
            overlay[rec.coord] = rec
        elif op == "delete":
            name = valid_coord(ch.get("name"), "delete.name")
            version = valid_coord(ch.get("version"), "delete.version")
            overlay[(name, version)] = None
        else:
            raise ValueError(f"unknown delta op: {op!r}")
    return overlay


# ---------------------------------------------------------------------------
# Snapshot read model
# ---------------------------------------------------------------------------


class SnapshotView:
    """Resolved read model of one snapshot (v1 full or v2 delta)."""

    def __init__(
        self,
        *,
        sid: str,
        revision: int,
        label: str,
        created_at: str,
        fmt: str,
        package_count: int,
        owned_graph: dict[Coord, PackageRecord] | None = None,
        layer: SnapshotLayer | None = None,
        overlay: dict[Coord, PackageRecord | None] | None = None,
        legacy_manifest: dict[str, Any] | None = None,
    ) -> None:
        self.sid = sid
        self.revision = revision
        self.label = label
        self.created_at = created_at
        self.fmt = fmt  # "v1" | "v2"
        self.package_count = package_count
        self._owned_graph = owned_graph or {}
        self.layer = layer
        self.overlay = overlay or {}
        self.legacy_manifest = legacy_manifest

    # -- construction ------------------------------------------------------

    @classmethod
    def from_v1(cls, doc: dict[str, Any], *, dirname: str) -> "SnapshotView":
        if doc.get("fmt") != SNAPSHOT_FORMAT:
            raise ValueError(f"unsupported snapshot format: {doc.get('fmt')!r}")
        sid = str(doc.get("snapshot_id") or "")
        validate_snapshot_id(sid)
        if sid != dirname:
            raise ValueError(f"snapshot id {sid!r} does not match directory {dirname!r}")
        rev = valid_revision(doc.get("revision"))
        packages = doc.get("packages")
        if not isinstance(packages, list):
            raise ValueError("v1 manifest missing packages list")
        graph: dict[Coord, PackageRecord] = {}
        for item in packages:
            rec = PackageRecord.from_dict(item)
            if rec.coord in graph:
                raise ValueError(f"duplicate coordinate in manifest: {rec.coord}")
            graph[rec.coord] = rec
        return cls(
            sid=sid, revision=rev, label=str(doc.get("label") or ""),
            created_at=str(doc.get("created_at") or ""), fmt="v1",
            package_count=len(graph), owned_graph=graph, legacy_manifest=doc,
        )

    @classmethod
    def from_v2(
        cls,
        doc: dict[str, Any],
        *,
        dirname: str,
        layers: Mapping[str, SnapshotLayer],
    ) -> "SnapshotView":
        if doc.get("fmt") != SNAPSHOT_FORMAT_V2:
            raise ValueError(f"unsupported snapshot format: {doc.get('fmt')!r}")
        sid = str(doc.get("snapshot_id") or "")
        validate_snapshot_id(sid)
        if sid != dirname:
            raise ValueError(f"snapshot id {sid!r} does not match directory {dirname!r}")
        rev = valid_revision(doc.get("revision"))
        anchor = doc.get("anchor")
        if not isinstance(anchor, dict):
            raise ValueError("v2 snapshot missing anchor")
        layer_name = _safe_layer_name(anchor.get("layer"))
        anchor_rev = valid_revision(anchor.get("revision"))
        layer = layers.get(layer_name)
        if layer is None:
            raise ValueError(f"anchor layer {layer_name} is missing or corrupt")
        if layer.rev != anchor_rev:
            raise ValueError(
                f"anchor revision mismatch: doc={anchor_rev} layer={layer.rev}"
            )
        changes = doc.get("changes", [])
        if not isinstance(changes, list):
            raise ValueError("v2 snapshot changes must be a list")
        overlay = apply_changes(changes, layer.graph)
        provisional = cls(
            sid=sid, revision=rev, label=str(doc.get("label") or ""),
            created_at=str(doc.get("created_at") or ""), fmt="v2",
            package_count=0, layer=layer, overlay=overlay,
        )
        # Resolve the true visible count from the shared layer + overlay so a
        # stale counter in a hand-crafted document cannot skew descriptors.
        package_count = len(list(provisional.iter_visible()))
        return cls(
            sid=sid, revision=rev, label=str(doc.get("label") or ""),
            created_at=str(doc.get("created_at") or ""), fmt="v2",
            package_count=package_count, layer=layer, overlay=overlay,
        )

    # -- read model --------------------------------------------------------

    def graph(self) -> Mapping[Coord, PackageRecord]:
        if self.fmt == "v1":
            return self._owned_graph
        assert self.layer is not None
        return OverlayGraph(self.layer.graph, self.overlay)

    def record(self, coord: Coord) -> PackageRecord | None:
        return self.graph().get(coord)

    def iter_visible(self) -> Iterable[PackageRecord]:
        if self.fmt == "v1":
            yield from self._owned_graph.values()
            return
        assert self.layer is not None
        base = self.layer.graph
        for c, rec in base.items():
            ov = self.overlay.get(c, _MISSING)
            if ov is _MISSING:
                yield rec
            elif ov is not None:
                yield ov
        for c, rec in self.overlay.items():
            if c not in base and rec is not None:
                yield rec

    def pinned_shas(self) -> set[str]:
        """Content hashes that compaction/GC must retain for this snapshot."""
        return {rec.sha256 for rec in self.iter_visible()}

    def materialize_manifest(self) -> dict[str, Any]:
        """Produce the original v1-shaped full catalog document for the API."""
        records = sorted(self.iter_visible(), key=lambda r: r.coord)
        return {
            "fmt": SNAPSHOT_FORMAT,
            "snapshot_id": self.sid,
            "revision": self.revision,
            "label": self.label,
            "created_at": self.created_at,
            "packages": [r.to_dict() for r in records],
        }

    def layer_name(self) -> str | None:
        return self.layer.name if self.layer is not None else None


def write_v2_doc(paths: Any, sid: str, doc: dict[str, Any]) -> Path:
    validate_snapshot_id(sid)
    d = paths.snap_dir / sid
    d.mkdir(parents=True, exist_ok=True)
    data = json.dumps(doc, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False).encode("utf-8")
    return atomic_write_bytes(d / SNAP_DOC_NAME, data, tmp_prefix=".snapshot.json.tmp")


# ---------------------------------------------------------------------------
# Disk scan / residual purge (used by recovery and engine reload)
# ---------------------------------------------------------------------------


@dataclass
class SnapshotScan:
    views: list[SnapshotView]
    invalid: list[dict[str, str]]
    layers: dict[str, SnapshotLayer]
    corrupt_layers: list[tuple[Path, str]]


def _load_dir_view(d: Path, layers: Mapping[str, SnapshotLayer]) -> SnapshotView:
    doc_path = d / SNAP_DOC_NAME
    if doc_path.is_file():
        doc = read_json(doc_path)
        if not isinstance(doc, dict):
            raise ValueError("snapshot document is not a JSON object")
        return SnapshotView.from_v2(doc, dirname=d.name, layers=layers)
    manifest_path = d / LEGACY_MANIFEST_NAME
    if manifest_path.is_file():
        doc = read_json(manifest_path)
        if not isinstance(doc, dict):
            raise ValueError("manifest is not a JSON object")
        return SnapshotView.from_v1(doc, dirname=d.name)
    raise FileNotFoundError("snapshot directory has neither snapshot.json nor manifest.json")


def scan_snapshots(paths: Any) -> SnapshotScan:
    """Read all snapshot views and layers without modifying the disk."""
    layer_store = LayerStore(paths)
    layers: dict[str, SnapshotLayer] = {}
    corrupt_layers: list[tuple[Path, str]] = []
    for p in layer_store.list_paths():
        try:
            layer = layer_store.load(p)
            layers[p.name] = layer
        except Exception as exc:  # noqa: BLE001 - reported as recovery residual
            corrupt_layers.append((p, f"{type(exc).__name__}: {exc}"))

    views: list[SnapshotView] = []
    invalid: list[dict[str, str]] = []
    snap_root = paths.snap_dir
    if snap_root.exists():
        for d in sorted(snap_root.iterdir(), key=lambda p: p.name):
            if not d.is_dir() or d.name == LAYERS_DIRNAME:
                continue
            try:
                views.append(_load_dir_view(d, layers))
            except Exception as exc:  # noqa: BLE001
                invalid.append({
                    "snapshot_id": d.name,
                    "error": f"{type(exc).__name__}: {exc}",
                })
    return SnapshotScan(views=views, invalid=invalid, layers=layers,
                         corrupt_layers=corrupt_layers)


def purge_scan_residuals(paths: Any, scan: SnapshotScan) -> list[str]:
    """Remove half-written/invalid snapshot dirs and unused/bad layers.

    Returns repository-relative paths removed.  Called by recovery so that a
    repaired root contains only intact snapshots of valid revisions and the
    shared layers actually referenced by them.
    """
    removed: list[str] = []

    for item in scan.invalid:
        d = paths.snap_dir / item["snapshot_id"]
        if d.is_dir() and d.name != LAYERS_DIRNAME:
            shutil.rmtree(d, ignore_errors=True)
            removed.append(str(d.relative_to(paths.root)))

    for p, _err in scan.corrupt_layers:
        try:
            p.unlink()
            removed.append(str(p.relative_to(paths.root)))
        except FileNotFoundError:
            pass

    referenced = {
        v.layer_name() for v in scan.views
        if v.fmt == "v2" and v.layer is not None
    }
    for name, layer in scan.layers.items():
        if name not in referenced:
            try:
                layer.path.unlink()
                removed.append(str(layer.path.relative_to(paths.root)))
            except FileNotFoundError:
                pass

    # Defensive sweep: a snapshot is always a directory; a loose file named
    # like a snapshot at the snapshot root is a half-written residual.
    snap_root = paths.snap_dir
    if snap_root.exists():
        for p in sorted(snap_root.iterdir()):
            try:
                if p.is_file() and p.name.startswith(_SID_PREFIX):
                    p.unlink()
                    removed.append(str(p.relative_to(paths.root)))
            except FileNotFoundError:
                pass

    return sorted(set(removed))
