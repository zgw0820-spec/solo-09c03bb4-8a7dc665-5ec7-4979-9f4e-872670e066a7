"""Artifact repository: WAL + immutable index segments + content-addressed packages.

Stdlib-only implementation. See README.md for the HTTP API and storage layout.
"""

__version__ = "1.1.0"
WAL_FORMAT = "artrepo-wal/1"
# Wire/manifest format of the self-contained full catalog returned by the API
# and stored by legacy (v1) snapshot volumes.
SNAPSHOT_FORMAT = "artrepo-snapshot/1"
# Compact delta snapshots (v2): a small snapshot document plus a shared,
# immutable full-catalog anchor layer.
SNAPSHOT_FORMAT_V2 = "artrepo-snapshot/2"
SNAPSHOT_LAYER_FORMAT = "artrepo-snapshot-layer/1"
INDEX_FORMAT = "artrepo-index/1"
