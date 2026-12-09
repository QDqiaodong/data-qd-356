"""Durable rework (返工) state for the dual-machine bench.

Enabled with ``--rework-state DIR`` alongside ``--devices``. The directory holds
one atomic JSON snapshot (``rework-state.json``) of:

* the ordinary text jobs accepted by the rework-enabled spool (identity,
  label, selected printer, state, verified receipt, winning collector and
  rework role), so accepted identities, pending tasks, physical sheet
  positions and successful pickups survive a sudden spool exit and restart;
* every confirmed rework application keyed by the original job id, including
  the verified old-paper evidence ``{printer, sheet}`` (captured before a
  handover reclaim can remove the journal row), the exact scan-back result
  for idempotent retries and the release decision for the correction.

Only compact metadata lives here; the physical records stay in the two paper
journals, which remain the independent physical truth. The original job and
the replacement job share the ordinary job identity space and each counts as
one of the preserved 32 active / 512 identity limits.
"""

import json
import os
from pathlib import Path

REWORK_STATE_FILENAME = "rework-state.json"
STATE_VERSION = 1


class ReworkStore:
    """Atomic durable snapshot of ordinary jobs and rework records."""

    def __init__(self, directory):
        self.dir = Path(directory)
        self.path = self.dir / REWORK_STATE_FILENAME
        # job id -> durable ordinary-text job snapshot (plain dicts).
        self.jobs = {}
        # original job id -> rework record (plain dict).
        self.reworks = {}
        self.dir.mkdir(parents=True, exist_ok=True)
        self._load()
        self.sweep_temp_files()

    def _load(self):
        if not self.path.exists():
            return
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            # A corrupt snapshot must not take the service down: the paper
            # journals and the live protocol still work; start a fresh store.
            raw = {}
        if not isinstance(raw, dict):
            return
        jobs = raw.get("jobs")
        reworks = raw.get("reworks")
        if isinstance(jobs, dict):
            self.jobs = {
                str(job_id): dict(snapshot)
                for job_id, snapshot in jobs.items()
                if isinstance(job_id, str) and isinstance(snapshot, dict)
            }
        if isinstance(reworks, dict):
            self.reworks = {
                str(job_id): dict(record)
                for job_id, record in reworks.items()
                if isinstance(job_id, str) and isinstance(record, dict)
            }

    def persist(self):
        """Atomically replace the snapshot and fsync the directory."""
        payload = {
            "version": STATE_VERSION,
            "jobs": self.jobs,
            "reworks": self.reworks,
        }
        tmp = self.dir / f".{REWORK_STATE_FILENAME}.{os.getpid()}.tmp"
        with tmp.open("w", encoding="utf-8") as handle:
            handle.write(json.dumps(payload, ensure_ascii=False, sort_keys=True))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, self.path)
        try:
            fd = os.open(str(self.dir), os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)

    def sweep_temp_files(self):
        """Remove temp files left by a process killed mid-atomic-write."""
        for tmp in self.dir.glob(f".{REWORK_STATE_FILENAME}.*.tmp"):
            try:
                tmp.unlink()
            except OSError:
                pass
