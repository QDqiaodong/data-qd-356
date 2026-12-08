"""Durable per-printer paper handover (交班) support.

A handover batch freezes a contiguous prefix of one printer's physical paper
journal. Batch numbers are namespaced by printer: the same batch id on
``west`` and ``east`` are independent. At most one batch per printer is
unreclaimed; the receipt of the most recently reclaimed batch is retained so
that exact retries (``paper_ack`` / ``paper_reclaim`` / ``paper_close``)
reproduce the original result after a sudden process exit.

Only compact batch metadata lives in the ``--paper-state`` directory. The
frozen rows themselves remain the original NDJSON records in the two
``--paper`` journals until a confirmed reclaim rewrites the journal and
removes exactly the acknowledged prefix.
"""

import hashlib
import json
import os
import re
from pathlib import Path

# A batch freezes 1..256 sheets inclusive.
BATCH_MAX_SHEETS = 256
PAGE_SIZE = 4

DIGEST_RE = re.compile(r"[0-9a-fA-F]{64}\Z")
STATE_FILENAME = "handover-state.json"


def canonical_line(record):
    """One digest input line: compact UTF-8 JSON with sorted keys + LF."""
    return (json.dumps(record, ensure_ascii=False, sort_keys=True,
                       separators=(",", ":")) + "\n").encode("utf-8")


def batch_sha256(rows):
    """SHA-256 over frozen rows ordered by ascending paper number.

    Every row is serialized as a single compact, key-sorted, Unicode-preserved
    JSON line terminated by LF; the digest is the lowercase hex digest of the
    concatenation.
    """
    digest = hashlib.sha256()
    for row in sorted(rows, key=lambda item: item["sheet"]):
        digest.update(canonical_line(row))
    return digest.hexdigest()


def read_journal(path):
    """Read an NDJSON paper journal into a list of record dicts."""
    path = Path(path)
    rows = []
    if not path.exists():
        return rows
    with path.open("rb") as handle:
        for raw in handle.read().split(b"\n"):
            if not raw.strip():
                continue
            rows.append(json.loads(raw.decode("utf-8")))
    return rows


def rewrite_journal_prefix_removed(path, through):
    """Remove every journal line whose sheet number is <= ``through``.

    The retained records are written back as their original raw NDJSON bytes
    (the ``--paper`` path keeps serving the same original format), via a
    same-directory temp file and atomic replace. Returns the number of
    retained lines.
    """
    path = Path(path)
    data = path.read_bytes() if path.exists() else b""
    kept = []
    for segment in data.split(b"\n"):
        if not segment.strip():
            continue
        record = json.loads(segment.decode("utf-8"))
        if record["sheet"] > through:
            kept.append(segment + b"\n")
    parent = path.parent
    parent.mkdir(parents=True, exist_ok=True)
    tmp = parent / f".{path.name}.reclaim.{os.getpid()}.{len(kept)}.tmp"
    try:
        with tmp.open("wb") as handle:
            handle.write(b"".join(kept))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
        _fsync_directory(parent)
    finally:
        try:
            tmp.unlink()
        except FileNotFoundError:
            pass
    return len(kept)


def _fsync_directory(directory):
    try:
        fd = os.open(str(directory), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


class PaperStateStore:
    """Durable handover metadata for every registered printer."""

    def __init__(self, directory):
        self.dir = Path(directory)
        self.path = self.dir / STATE_FILENAME
        # printer name -> {
        #   "reclaimed_through": int,   # highest sheet removed by reclaim
        #   "seq": int,                 # generator counter for auto batch ids
        #   "open": batch record|None, # the one unreclaimed batch
        #   "last": bill record|None,   # most recently reclaimed receipt
        # }
        self.printers = {}
        self.dir.mkdir(parents=True, exist_ok=True)
        self._load()
        self.sweep_temp_files()

    def _load(self):
        if not self.path.exists():
            return
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            # A corrupt state file must not take the service down; the paper
            # journals remain the physical source of truth and a fresh state
            # starts from the current prefix boundary.
            raw = {}
        printers = raw.get("printers") if isinstance(raw, dict) else None
        if isinstance(printers, dict):
            for name, state in printers.items():
                if isinstance(name, str) and isinstance(state, dict):
                    self.printers[name] = self._normalise(state)

    @staticmethod
    def _normalise(state):
        return {
            "reclaimed_through": int(state.get("reclaimed_through", 0) or 0),
            "seq": int(state.get("seq", 0) or 0),
            "open": state.get("open") if isinstance(state.get("open"), dict) else None,
            "last": state.get("last") if isinstance(state.get("last"), dict) else None,
        }

    def ensure_printer(self, printer):
        state = self.printers.get(printer)
        if state is None:
            state = {"reclaimed_through": 0, "seq": 0, "open": None, "last": None}
            self.printers[printer] = state
        else:
            state = self._normalise(state)
            self.printers[printer] = state
        return state

    def persist(self):
        payload = {"version": 1, "printers": self.printers}
        tmp = self.dir / f".{STATE_FILENAME}.{os.getpid()}.tmp"
        with tmp.open("w", encoding="utf-8") as handle:
            handle.write(json.dumps(payload, ensure_ascii=False, sort_keys=True))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, self.path)
        _fsync_directory(self.dir)

    def sweep_temp_files(self, paper_parents=()):
        """Remove temp files left by a process killed mid-atomic-write."""
        patterns = [self.dir.glob(".handover-state.*.tmp")]
        for parent in paper_parents:
            patterns.append(Path(parent).glob(".*.reclaim.*.tmp"))
        for iterator in patterns:
            for tmp in iterator:
                try:
                    tmp.unlink()
                except OSError:
                    pass

    @staticmethod
    def bill(batch):
        return {
            "ok": True,
            "printer": batch["printer"],
            "batch": batch["batch"],
            "first": batch["first"],
            "through": batch["through"],
            "sha256": batch["sha256"],
        }

    @staticmethod
    def echo(batch):
        return {
            "ok": True,
            "printer": batch["printer"],
            "batch": batch["batch"],
            "through": batch["through"],
        }

    def find(self, printer, batch_id, state):
        """Return ``(location, record)`` for a known batch id.

        ``location`` is ``"open"`` (the single unreclaimed batch) or
        ``"last"`` (the retained most-recently-reclaimed receipt).
        """
        open_batch = state.get("open")
        if open_batch is not None and open_batch.get("batch") == batch_id \
                and open_batch.get("printer") == printer:
            return "open", open_batch
        last = state.get("last")
        if last is not None and last.get("batch") == batch_id \
                and last.get("printer") == printer:
            return "last", last
        return None
