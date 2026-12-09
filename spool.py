"""Label spool for a local dispatch bench.

With a single ``--device`` it keeps the original one-FIFO-worker behavior.
With ``--devices`` it runs one worker per printer, supports online switching
and reconciles every job against the physical paper journals so that each
job ejects at most one sheet across both machines.

With ``--paper-state DIR`` the shift-handover batch protocol and with
``--rework-state DIR`` the durable cross-restart wrong-label rework protocol
are enabled. With ``--table-socket PATH`` the two printers may share one
physical outfeed table: ``table_submit`` designates a job for one printer and
``table_take`` hands the one sheet on the table to a scanner.
"""

import argparse
import asyncio
import base64
import json
import math
import os
import uuid
from dataclasses import dataclass, field
from pathlib import Path

from paper_handover import (
    BATCH_MAX_SHEETS,
    DIGEST_RE,
    PAGE_SIZE,
    PaperStateStore,
    batch_sha256,
    read_journal,
    rewrite_journal_prefix_removed,
)
from rework_state import ReworkStore
from raster import (
    CHUNK_MAX,
    RasterError,
    column_black_counts,
    decode_chunk,
    parse_lr1,
    row_black_counts,
)
from wire import ProtocolError, exchange, identifier, label, serve


MAX_ACTIVE = 32
MAX_JOBS = 512
MAX_KIT_PARTS = 8
MIN_KIT_PARTS = 2
WATCH_INTERVAL = 0.02
# How often the rework reconciliation discovers stranded old-paper evidence
# and checks whether a held original attempt's device process is gone.
REWORK_INTERVAL = 0.1
# A fixture observe probe used by rework termination checks must stay short:
# it only reads in-memory phase state and never waits on a print gate.
REWORK_OBSERVE_TIMEOUT = 0.6
# A raster print may parse/rotate a multi-megapixel image inside the fixture;
# the ordinary ack timeout is tuned for tiny text labels and held gates.
RASTER_COMMAND_TIMEOUT = 15.0
# How often the spool reads the table's physical state. A ready shared sheet
# is dispatched on the next snapshot, so it reaches the table well inside the
# brief's two-second bound from submission or from the slot becoming free.
TABLE_HEALTH_INTERVAL = 0.05


def error(code):
    return {"ok": False, "error": code}


@dataclass
class RasterAssignment:
    """Fixed device/orientation choice for one accepted raster job.

    A successful ``raster_end`` binds the job to exactly one printer and one
    orientation; later ``switch`` calls never move it. ``sid`` is the device
    staging session that already holds the streamed LR1 bytes; ``raw`` keeps
    the validated image only so a restarted fixture can be re-streamed, and
    is dropped once the sheet is physically accounted.
    """

    sid: str
    orientation: str
    width: int
    height: int
    source_digest: str
    raw: bytes | None = None


@dataclass
class Upload:
    """One in-flight station raster upload, bound to its connection."""

    sid: str
    session: object
    raw: bytearray = field(default_factory=bytearray)
    chunks: int = 0
    # printer name -> {"opened": bool, "dead": bool} relay state.
    relays: dict = field(default_factory=dict)
    cleanup_scheduled: bool = False


@dataclass
class Job:
    job: str
    label_text: str
    state: str = "queued"
    receipt: dict | None = None
    target: str | None = None
    in_flight: bool = False
    attempts: int = 0
    collector: str | None = None
    accounted: bool = False
    kit: str | None = None
    priority: str | None = None
    # Set only for LR1 raster jobs; fixes the selected printer/orientation.
    raster: RasterAssignment | None = None
    # Printer generation whose process last received a command for this job.
    # A command that may still eject paper is never retried inside the same
    # process; only a restarted (higher-generation) process is offered it again.
    last_attempt_gen: int = -1
    # Rework chain role. ``"original"`` marks a wrong-label order locked by a
    # rework record (it is never printed or collected again);
    # ``"replacement"`` marks the corrected order reserved by rework_begin
    # (driven exclusively by the rework protocol until released).
    rework_role: str | None = None
    rework_link: str | None = None
    # Shared outfeed-table submission: the sheet exists only once the table
    # admits it, and its physical identity is the table's {printer,sheet}.
    shared: bool = False
    # Set once the table take has physically removed this shared sheet.
    taken: bool = False
    take_result: dict | None = None
    # Global submission sequence for the independent per-machine table order.
    seq: int = 0

    @property
    def label(self):
        return self.label_text

    def response(self):
        return {"ok": True, "job": self.job, "state": self.state, "receipt": self.receipt}


@dataclass
class Kit:
    """An ordered set of member jobs that must be delivered as one tearable unit."""

    kit: str
    members: list
    labels: dict
    printer: str
    state: str = "pending"
    receipt: dict | None = None
    spoiled: list = field(default_factory=list)
    collector: str | None = None

    def parts(self):
        return [(job_id, self.labels[job_id]) for job_id in self.members]

    def response(self):
        return {
            "ok": True,
            "kit": self.kit,
            "state": self.state,
            "receipt": self.receipt,
            "spoiled": [dict(entry) for entry in self.spoiled],
        }


@dataclass
class Device:
    name: str
    socket: str
    paper: Path
    generation: int = 0
    online: bool = False
    queue: asyncio.Queue = field(default_factory=asyncio.Queue)
    offered: set = field(default_factory=set)
    seen: int = 0
    buffer: bytes = b""
    sheets: int = 0
    # Expected sheet number of the next record parsed from the current file
    # generation. ``None`` anchors at the first record of the file, which is
    # what allows a reclaimed journal to start at a suffix sheet number
    # instead of always at one.
    next_sheet: int | None = None
    # Kit id currently being drained inline by this device's worker. Only one
    # queued anchor may drive a kit at a time; stale duplicate entries no-op.
    draining_kit: str | None = None
    # Raster head limits advertised by the fixture health reply. None means
    # the fixture is text-only (started without --raster-width/--raster-black).
    raster_width: int | None = None
    raster_black: int | None = None


class Spool:
    def __init__(self, initial, timeout, devices=None, paper_state=None,
                 rework_state=None, table_socket=None):
        self.timeout = timeout
        self.dual = devices is not None
        self.initial_path = initial
        if devices is None:
            self.devices = {}
            self.order = []
            self.device = None
        else:
            self.devices = {
                entry["printer"]: Device(entry["printer"], entry["socket"], Path(entry["paper"]))
                for entry in devices
            }
            self.order = [entry["printer"] for entry in devices]
            self.device = next(entry["printer"] for entry in devices
                               if entry["socket"] == initial)
        # ``--paper-state DIR`` enables the shift-handover protocol. The store
        # holds only durable batch metadata; paper rows stay in the journals.
        self.paper_store = (
            PaperStateStore(Path(paper_state)) if paper_state is not None else None
        )
        if self.paper_store is not None and self.dual:
            self.paper_store.sweep_temp_files(
                device.paper.parent for device in self.devices.values()
            )
        # ``--rework-state DIR`` enables durable cross-restart rework handling
        # for ordinary text orders. None keeps the original in-memory behavior.
        self.rework_store = (
            ReworkStore(Path(rework_state)) if rework_state is not None else None
        )
        self.jobs = {}
        self.kits = {}
        self.reworks = {}
        self.active = 0
        # Physical sheets observed in the journals, keyed by job id.
        self.physical = {}
        self._single_queue = asyncio.Queue()
        self._shutdown = asyncio.Event()
        # The single global in-flight raster upload. It is owned by exactly
        # one dispatch connection and is discarded on that connection close.
        self.active_upload: Upload | None = None
        # ``--table-socket PATH`` enables the shared single-slot outfeed table.
        # ``_table`` is the last snapshot the spool observed; None while the
        # table process is unreachable.
        self.table_socket = table_socket
        self._table = None
        self._table_tasks = {}
        self._take_futures = {}
        self._placement_busy = False
        self._shared_blocked = {}
        self._seq = 0
        if self.rework_store is not None:
            self._restore_rework_state()

    # ------------------------------------------------------------------ requests

    async def request(self, message, session=None):
        if not isinstance(message, dict):
            return error("bad_request")
        operation = message.get("op")
        if operation in ("raster_begin", "raster_chunk", "raster_end"):
            return await self._raster_request(message, operation, session)
        if operation == "health" and set(message) == {"op"}:
            return {"ok": True, "active": self.active}
        if operation == "printers" and self.dual and set(message) == {"op"}:
            return {"ok": True, "printers": [
                {"printer": name, "online": self.devices[name].online}
                for name in self.order]}
        if operation == "switch" and self.dual and set(message) == {"op", "printer"}:
            return await self.switch(message["printer"])
        if operation == "pickup" and self.dual and \
                set(message) == {"op", "job", "printer", "sheet", "collector"}:
            return self.pickup(message)
        if self.table_socket is not None and operation in (
                "table_submit", "table_take"):
            return await self._table_request(message, operation)
        if self.dual and operation == "kit_submit":
            return self.kit_submit(message)
        if self.dual and operation == "kit_status" and set(message) == {"op", "kit"}:
            return self.kit_status(message["kit"])
        if self.dual and operation == "kit_pickup" and \
                set(message) == {"op", "kit", "printer", "first", "count", "collector"}:
            return self.kit_pickup(message)
        if self.paper_store is not None and operation in (
                "paper_close", "paper_page", "paper_ack", "paper_reclaim"):
            return await self._paper_request(message, operation)
        if self.rework_store is not None and operation in (
                "rework_begin", "rework_status", "rework_return"):
            return self._rework_request(message, operation)
        if operation in ("table_submit", "table_take"):
            # These entrances only exist with a configured shared table.
            return error("bad_request")
        job_id = message.get("job")
        if not identifier(job_id):
            return error("bad_request")
        job = self.jobs.get(job_id)
        if operation == "status" and set(message) == {"op", "job"}:
            return job.response() if job else error("unknown_job")
        if operation != "submit":
            return error("bad_request")
        keys = set(message)
        if keys not in ({"op", "job", "label"},
                        {"op", "job", "label", "priority"}) \
                or not label(message.get("label")):
            return error("bad_request")
        priority = message.get("priority")
        if ("priority" in message and not self.dual) \
                or (self.dual and priority not in (None, "rush")):
            return error("bad_request")
        if job:
            if job.shared:
                # The shared-table identity is bound to its table entrance.
                return error("job_conflict")
            if job.rework_role == "replacement":
                # A correction identity is reserved and driven by the rework
                # protocol; the ordinary submit entrance never admits or
                # replays it, even with the identical corrected label.
                return error("job_conflict")
            return job.response() if job.label == message["label"] else error("job_conflict")
        if self.active >= MAX_ACTIVE or len(self.jobs) >= MAX_JOBS:
            return error("queue_full")
        target = self.device
        if self.dual and priority == "rush":
            target = self._rush_target()
        job = Job(job_id, message["label"], target=target, priority=priority)
        self.jobs[job_id] = job
        self.active += 1
        self._enqueue(job)
        self._save_rework_state()
        return job.response()

    # ------------------------------------------------------------------ rework

    def _restore_rework_state(self):
        """Rebuild ordinary-text jobs and rework records from the snapshot.

        Kit members and raster jobs are not part of the durable rework scope
        (their in-memory protocol behavior is unchanged across restart).
        Verified receipts are re-indexed as physical claims so a sheet whose
        journal row was later removed by a handover reclaim stays known.
        """
        store = self.rework_store
        for job_id, snap in store.jobs.items():
            receipt = snap.get("receipt")
            if receipt is not None and not (
                    isinstance(receipt, dict)
                    and identifier(receipt.get("printer"))
                    and type(receipt.get("sheet")) is int and receipt["sheet"] > 0):
                receipt = None
            job = Job(
                job_id,
                str(snap.get("label", "")),
                state=snap.get("state") if snap.get("state") in (
                    "queued", "printing", "printed", "uncertain", "canceled")
                else "queued",
                receipt=dict(receipt) if receipt else None,
                target=snap.get("target") if snap.get("target") in self.devices else self.device,
                attempts=int(snap.get("attempts", 0) or 0),
                collector=snap.get("collector")
                if isinstance(snap.get("collector"), str) else None,
                accounted=bool(snap.get("accounted", False)),
                priority=snap.get("priority") if snap.get("priority") in (None, "rush") else None,
                rework_role=snap.get("rework_role")
                if snap.get("rework_role") in ("original", "replacement") else None,
                rework_link=snap.get("rework_link")
                if isinstance(snap.get("rework_link"), str) else None,
            )
            self.jobs[job_id] = job
            if receipt is not None:
                self.physical[job_id] = {
                    "printer": receipt["printer"],
                    "sheet": receipt["sheet"],
                    "label": job.label_text,
                }
            if not job.accounted:
                # Every restored unresolved ordinary job still holds one of
                # the 32 pending-work slots.
                self.active += 1
        for job_id, record in store.reworks.items():
            if isinstance(record, dict) and identifier(job_id) \
                    and identifier(record.get("replacement")) \
                    and identifier(record.get("printer")) \
                    and record["printer"] in self.devices:
                self.reworks[job_id] = record
                # The rework record itself is durable old-paper evidence
                # (it may outlive a reclaimed journal row); seed the physical
                # index from it when the job snapshot has no receipt.
                evidence = record.get("original")
                if (isinstance(evidence, dict)
                        and identifier(evidence.get("printer"))
                        and type(evidence.get("sheet")) is int
                        and evidence["sheet"] > 0
                        and job_id not in self.physical):
                    job = self.jobs.get(job_id)
                    self.physical[job_id] = {
                        "printer": evidence["printer"],
                        "sheet": evidence["sheet"],
                        "label": job.label_text if job is not None else "",
                    }

    def _job_snapshot(self, job):
        return {
            "job": job.job,
            "label": job.label_text,
            "state": job.state,
            "receipt": dict(job.receipt) if job.receipt else None,
            "target": job.target,
            "attempts": job.attempts,
            "collector": job.collector,
            "accounted": job.accounted,
            "priority": job.priority,
            "rework_role": job.rework_role,
            "rework_link": job.rework_link,
        }

    def _save_rework_state(self):
        """Persist the ordinary-job identity space and all rework records."""
        if self.rework_store is None:
            return
        self.rework_store.jobs = {
            job_id: self._job_snapshot(job)
            for job_id, job in self.jobs.items()
            if job.kit is None and job.raster is None and not job.shared
        }
        self.rework_store.reworks = self.reworks
        try:
            self.rework_store.persist()
        except OSError:
            # Durability failures must not crash the live service; the paper
            # journals and in-memory state keep the walkthrough coherent.
            pass

    def _rework_request(self, message, operation):
        if operation == "rework_begin":
            return self.rework_begin(message)
        if operation == "rework_status":
            return self.rework_status(message)
        return self.rework_return(message)

    def rework_begin(self, message):
        if not isinstance(message, dict) or set(message) != {
                "op", "job", "replacement", "label", "printer"}:
            return error("bad_request")
        job_id = message["job"]
        replacement = message["replacement"]
        label_text = message["label"]
        printer = message["printer"]
        if not (identifier(job_id) and identifier(replacement)
                and label(label_text) and identifier(printer)):
            return error("bad_request")
        if printer not in self.devices:
            return error("bad_request")
        original = self.jobs.get(job_id)
        # Rework only applies to a plain-text original accepted in this mode.
        # Kit members, raster jobs and correction orders are not originals.
        if (original is None or original.kit is not None
                or original.raster is not None
                or original.rework_role == "replacement"):
            return error("unknown_job")
        known = self.reworks.get(job_id)
        if known is not None:
            # Exact retry reproduces the admission result; any changed content
            # (new number, corrected label or designated machine) conflicts.
            if (known["replacement"] == replacement
                    and known["label"] == label_text
                    and known["printer"] == printer):
                return {"ok": True, "job": job_id, "replacement": replacement}
            return error("job_conflict")
        # First application ordering: an already-collected original is the
        # strongest blocker, then identity collision, then capacity. The
        # whole check-and-commit is synchronous on the event loop, so a
        # concurrent first pickup either wins (collector set) or loses
        # (this record is committed and pickup sees rework_locked).
        if original.collector is not None:
            return error("picked_up")
        if replacement == job_id or self.jobs.get(replacement) is not None:
            return error("job_conflict")
        if self.active + 1 > MAX_ACTIVE or len(self.jobs) + 1 > MAX_JOBS:
            return error("queue_full")
        # Capture verified old-paper evidence right away. Even if a handover
        # reclaim later removes the journal row, the rework record remembers
        # exactly which {printer, sheet} must be scanned back.
        evidence = None
        physical = self.physical.get(job_id)
        if physical is not None:
            evidence = {"printer": physical["printer"], "sheet": physical["sheet"]}
        record = {
            "job": job_id,
            "replacement": replacement,
            "label": label_text,
            "printer": printer,
            "original": evidence,
            "returned": None,
            "return_result": None,
            "released": False,
            "release_reason": None,
        }
        self.reworks[job_id] = record
        original.rework_role = "original"
        original.rework_link = replacement
        # Reserve the correction identity and one pending slot from now on,
        # but do NOT enqueue it: release only happens after the old paper
        # obligation is discharged or the original is proven never printed.
        correction = Job(replacement, label_text, state="queued", target=printer,
                         rework_role="replacement", rework_link=job_id)
        self.jobs[replacement] = correction
        self.active += 1
        self._save_rework_state()
        return {"ok": True, "job": job_id, "replacement": replacement}

    def rework_status(self, message):
        if not isinstance(message, dict) or set(message) != {"op", "job"} \
                or not identifier(message.get("job")):
            return error("bad_request")
        job_id = message["job"]
        record = self.reworks.get(job_id)
        if record is None:
            return error("unknown_rework")
        # Cheap synchronous evidence convergence from the paper-watcher index;
        # the background reconciliation handles device-termination probes.
        if not record.get("released") and record.get("original") is None:
            physical = self.physical.get(job_id)
            if physical is not None:
                record["original"] = {
                    "printer": physical["printer"], "sheet": physical["sheet"]}
                self._save_rework_state()
        state = self._rework_state_name(record)
        return {
            "ok": True,
            "job": job_id,
            "replacement": record["replacement"],
            "state": state,
            "original": dict(record["original"]) if record.get("original") else None,
        }

    @staticmethod
    def _rework_state_name(record):
        if record.get("released"):
            return "released"
        if record.get("original") is not None and record.get("returned") is None:
            return "return_required"
        return "pending"

    def rework_return(self, message):
        if not isinstance(message, dict) or set(message) != {
                "op", "job", "printer", "sheet"}:
            return error("bad_request")
        job_id = message["job"]
        printer = message["printer"]
        sheet = message["sheet"]
        if not (identifier(job_id) and identifier(printer)
                and type(sheet) is int and sheet > 0):
            return error("bad_request")
        record = self.reworks.get(job_id)
        if record is None:
            return error("unknown_rework")
        # A correct scan is durable and its exact retry reproduces the echo,
        # including after a sudden spool restart.
        if record.get("return_result") is not None:
            return dict(record["return_result"])
        if not record.get("released") and record.get("original") is None:
            physical = self.physical.get(job_id)
            if physical is not None:
                record["original"] = {
                    "printer": physical["printer"], "sheet": physical["sheet"]}
        evidence = record.get("original")
        if evidence is None:
            # The old sheet position is not yet verified: neither a missing
            # acknowledgement nor an absent journal row proves no paper.
            return error("not_ready")
        if evidence["printer"] != printer or evidence["sheet"] != sheet:
            return error("wrong_sheet")
        result = {"ok": True, "job": job_id, "printer": printer, "sheet": sheet}
        record["returned"] = {"printer": printer, "sheet": sheet}
        record["return_result"] = dict(result)
        self._release_correction(record, reason="returned")
        self._save_rework_state()
        return result

    def _release_correction(self, record, reason):
        """Mark the correction releasable and offer it to its fixed printer."""
        record["released"] = True
        record["release_reason"] = reason
        correction = self.jobs.get(record["replacement"])
        if correction is not None and correction.state not in ("printed",):
            correction.state = "queued"
        device = self.devices.get(record["printer"])
        if device is not None and device.online and correction is not None:
            self._offer(device, correction)

    async def _observe_phase(self, device, job_id):
        try:
            reply = await asyncio.wait_for(
                exchange(device.socket, {"op": "observe", "job": job_id}),
                REWORK_OBSERVE_TIMEOUT,
            )
        except (OSError, TimeoutError, ProtocolError):
            return None
        if isinstance(reply, dict) and reply.get("ok") is True:
            return reply.get("phase")
        return None

    async def _find_job_in_books(self, job_id):
        """Directly inspect both current paper journals for one old job."""
        for name in self.order:
            device = self.devices[name]
            try:
                rows = await asyncio.to_thread(read_journal, device.paper)
            except OSError:
                continue
            for row in rows:
                if isinstance(row, dict) and row.get("job") == job_id:
                    return {"printer": row.get("printer", name),
                            "sheet": row.get("sheet")}
        return None

    async def _rework_reconcile(self):
        """Converge every open rework record toward the release decision.

        * Verified paper evidence (watcher index or a direct journal scan)
          turns a pending record into ``return_required`` and is persisted.
        * With no evidence, the correction is released without a scan only
          when the original attempt is provably dead and the current device
          process has no phase record for the job (a fixture restart or a
          confirmed cancellation). A held gate still answering
          ``before_output``/``after_output`` keeps the record pending.
        * Released corrections are (re)offered to their fixed printer.
        """
        if self.rework_store is None:
            return
        changed = False
        for record in list(self.reworks.values()):
            job_id = record["job"]
            if record.get("released"):
                correction = self.jobs.get(record["replacement"])
                device = self.devices.get(record["printer"])
                # Only heal a correction that is still queued and has never
                # been attempted. A printing/in-flight attempt or an
                # uncertain attempt on this device generation must converge
                # via the paper watcher or a device-restart reoffer, never
                # via a periodic duplicate enqueue.
                if (correction is not None and device is not None
                        and device.online
                        and correction.state == "queued"
                        and not correction.in_flight
                        and record["replacement"] not in self.physical):
                    self._offer(device, correction)
                continue
            if record.get("returned") is not None:
                continue
            evidence = record.get("original")
            if evidence is None:
                physical = self.physical.get(job_id)
                if physical is not None:
                    evidence = {"printer": physical["printer"],
                                "sheet": physical["sheet"]}
                else:
                    evidence = await self._find_job_in_books(job_id)
            if evidence is not None:
                if record.get("original") != evidence:
                    record["original"] = evidence
                    changed = True
                continue
            original = self.jobs.get(job_id)
            if original is None or original.target not in self.devices:
                continue
            device = self.devices[original.target]
            if not device.online:
                if await self._probe(device):
                    self._mark_online(device)
            if not device.online:
                # The old station is unreachable; its attempt may still print
                # later, so the obligation stays unresolved.
                continue
            phase = await self._observe_phase(device, job_id)
            if phase not in ("unseen", "canceled"):
                # The live fixture process still knows the attempt (held gate
                # or stranded after-output): the result is not determined.
                continue
            # The current device process has no live phase for this job and
            # neither book contains its sheet: the old action terminated
            # without paper and can never produce it again.
            record["released"] = True
            record["release_reason"] = "never_printed"
            original.state = "canceled"
            original.receipt = None
            original.in_flight = False
            if not original.accounted:
                original.accounted = True
                self.active -= 1
            correction = self.jobs.get(record["replacement"])
            if correction is not None:
                correction.state = "queued"
            target = self.devices[record["printer"]]
            if target.online and correction is not None:
                self._offer(target, correction)
            changed = True
        if changed:
            self._save_rework_state()

    async def _rework_loop(self):
        while not self._shutdown.is_set():
            await asyncio.sleep(REWORK_INTERVAL)
            try:
                await self._rework_reconcile()
            except asyncio.CancelledError:
                raise
            except Exception:
                # Reconciliation must never take the dispatch service down.
                continue

    # ------------------------------------------------------------------ raster

    async def _raster_request(self, message, operation, session):
        # The chunked raster protocol is part of the two-machine bench only.
        if not self.dual:
            return error("bad_request")
        if operation == "raster_begin":
            return await self._raster_begin(message, session)
        if operation == "raster_chunk":
            return await self._raster_chunk(message, session)
        return await self._raster_end(message, session)

    def _upload_for(self, session):
        """The live upload bound to this exact connection, if any."""
        if session is None:
            return None
        upload = getattr(session, "upload", None)
        if upload is not None and upload is self.active_upload:
            return upload
        return None

    async def _raster_begin(self, message, session):
        if set(message) != {"op"}:
            return error("bad_request")
        # Global limit: at most one upload in flight across all connections.
        if self.active_upload is not None:
            return error("queue_full")
        upload = Upload(sid=uuid.uuid4().hex, session=session)
        self.active_upload = upload
        if session is not None:
            session.upload = upload
            # Disconnecting the initiating connection discards the upload.
            session.on_close(lambda: self._on_upload_connection_closed(upload))
        # Learn the fixtures' raster caps before streaming so chunks have
        # targets and the end-of-upload selection sees fresh reachability.
        await self._refresh_devices()
        return {"ok": True}

    async def _raster_chunk(self, message, session):
        if set(message) != {"op", "data"} or not isinstance(message.get("data"), str):
            return error("bad_request")
        upload = self._upload_for(session)
        if upload is None:
            # chunk before begin, or after the upload was released/failed.
            return error("bad_request")
        try:
            chunk = decode_chunk(message["data"])
        except RasterError:
            # Base64 damage is raster corruption discovered right away.
            await self._discard_upload(upload, abort_devices=True)
            return error("bad_raster")
        upload.raw.extend(chunk)
        upload.chunks += 1
        # Pipeline each decoded slice to every raster-capable device while the
        # station is still uploading. The final slice is the only bulk the
        # last-chunk-to-print window has to carry over the control sockets.
        await self._relay_chunk(upload, chunk, upload.chunks)
        return {"ok": True}

    async def _raster_end(self, message, session):
        if set(message) != {"op", "job"} or not identifier(message.get("job")):
            return error("bad_request")
        upload = self._upload_for(session)
        if upload is None:
            return error("bad_request")
        job_id = message["job"]

        # 1) Validate the complete image first: Base64 is already strict, but
        #    header, rows, run bounds, CRC and the absence of trailer data are
        #    only decidable once every slice is concatenated.
        try:
            raster = await asyncio.to_thread(parse_lr1, bytes(upload.raw))
        except RasterError:
            await self._discard_upload(upload, abort_devices=True)
            return error("bad_raster")
        fingerprint = (raster.width, raster.height, raster.digest)

        # 2) The job identity shares the ordinary job/kit-member namespace.
        existing = self.jobs.get(job_id)
        if existing is not None:
            info = existing.raster
            if info is not None and (info.width, info.height,
                                     info.source_digest) == fingerprint:
                # Same name, same size and same pixels: an exact retry returns
                # the original state and consumes no new slot or quota.
                await self._discard_upload(upload, abort_devices=True)
                return existing.response()
            # Same identity as a text job, a kit member or a different image.
            # The finished upload is rejected and its global slot is released.
            await self._discard_upload(upload, abort_devices=True)
            return error("job_conflict")

        # 3) Capacity: one accepted-but-not-physical raster sheet globally,
        #    on top of the preserved 32 active / 512 identity limits.
        if any(job.raster is not None and job.job not in self.physical
               for job in self.jobs.values()):
            await self._discard_upload(upload, abort_devices=True)
            return error("queue_full")
        if self.active >= MAX_ACTIVE or len(self.jobs) >= MAX_JOBS:
            await self._discard_upload(upload, abort_devices=True)
            return error("queue_full")

        # 4) Device and orientation qualification against live head limits.
        await self._refresh_devices()
        choice = self._select_raster_device(raster)
        if choice is None:
            await self._discard_upload(upload, abort_devices=True)
            return error("no_raster_printer")
        printer_name, orientation = choice
        info = RasterAssignment(
            sid=upload.sid,
            orientation=orientation,
            width=raster.width,
            height=raster.height,
            source_digest=raster.digest,
            raw=bytes(raster.raw),
        )
        # The job's stored label is the source-image LR1 identity; the fixture
        # independently writes the orientation-specific label on the paper.
        source_label = f"LR1:{raster.width}x{raster.height}:{raster.digest}"
        job = Job(job_id, source_label, target=printer_name, raster=info)
        self.jobs[job_id] = job
        self.active += 1
        self._enqueue(job)
        # Snapshot the submit-shaped success reply before any await: the worker
        # may transition the job to "printing" while session cleanup runs,
        # but raster_end must return the same admission response as submit.
        reply = job.response()

        # The upload slot is released at acceptance. Keep the staged stream on
        # the chosen device (the worker commits it by sid); tear down the
        # redundant streams on every other device.
        await self._discard_upload(upload, abort_devices=True,
                                   keep_device=printer_name)
        return reply

    async def _discard_upload(self, upload, abort_devices, keep_device=None):
        if self.active_upload is upload:
            self.active_upload = None
        if upload.session is not None:
            upload.session.upload = None
        if abort_devices and not upload.cleanup_scheduled:
            upload.cleanup_scheduled = True
            await self._abort_device_sessions(upload, keep_device)

    async def _abort_device_sessions(self, upload, keep_device=None):
        for name, state in list(upload.relays.items()):
            if name == keep_device or not state.get("opened"):
                continue
            device = self.devices.get(name)
            if device is None:
                continue
            try:
                await asyncio.wait_for(
                    exchange(device.socket,
                             {"op": "raster_abort", "sid": upload.sid}),
                    self.timeout,
                )
            except (OSError, TimeoutError, ProtocolError):
                pass

    def _on_upload_connection_closed(self, upload):
        # Synchronous close listener: release the global upload slot and
        # schedule best-effort cleanup of the staged device streams.
        if self.active_upload is upload:
            self.active_upload = None
        if upload.session is not None:
            upload.session.upload = None
        if not upload.cleanup_scheduled:
            upload.cleanup_scheduled = True
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                return
            loop.create_task(self._abort_device_sessions(upload))

    # ---------------------------------------------------------- shared table

    async def _table_request(self, message, operation):
        if operation == "table_submit":
            return self.table_submit(message)
        return await self.table_take(message)

    def table_submit(self, message):
        if not isinstance(message, dict) or set(message) != {
                "op", "job", "label", "printer"}:
            return error("bad_request")
        job_id, label_text, printer = (
            message["job"], message["label"], message["printer"])
        if not (identifier(job_id) and label(label_text) and identifier(printer)):
            return error("bad_request")
        if printer not in self.devices:
            return error("bad_request")
        job = self.jobs.get(job_id)
        if job is not None:
            # The same identity with the same content and machine is the
            # original submission retried: it never consumes a new sheet.
            if job.shared and job.label_text == label_text and job.target == printer:
                return job.response()
            return error("job_conflict")
        if self.active >= MAX_ACTIVE or len(self.jobs) >= MAX_JOBS:
            return error("queue_full")
        job = Job(job_id, label_text, target=printer, shared=True,
                  seq=self._next_seq())
        self.jobs[job_id] = job
        self.active += 1
        # A shared job is never queued on a device worker: it is placed only
        # through this spool's table scheduling, which lets the two machines
        # keep independent submission order while sharing one slot. A sheet
        # already physically on the table (e.g. a retry after a spool restart)
        # is adopted from the latest snapshot immediately.
        return job.response()


    def _next_seq(self):
        self._seq += 1
        return self._seq

    # --- shared placement -------------------------------------------------

    def _table_item_is_pending(self, job_id):
        return job_id in self._table_tasks

    def _table_head(self, name):
        waiting = [job for job in self.jobs.values()
                   if job.shared and job.target == name
                   and not job.taken and self.physical.get(job.job) is None]
        if not waiting:
            return None
        waiting.sort(key=lambda job: job.seq)
        return waiting[0]

    def _shared_attempt_live(self, job):
        """An attempt of this shared job may still be sitting in the printer."""
        if job.job in self.physical or job.taken:
            return False
        if job.state not in ("printing", "uncertain"):
            return False
        device = self.devices.get(job.target)
        return device is not None and job.last_attempt_gen == device.generation

    def _shared_head_free(self, name):
        """True when this machine may supply a shared sheet right now.

        The head of each machine is chosen by that machine's own submission
        order. A machine whose head has already reached the table (waiting for
        a take), whose earlier attempt may still be in the printer, or whose
        live process is stopped in an earlier ordinary command cannot compete
        for the free slot.
        """
        device = self.devices.get(name)
        if device is None or not device.online:
            return False
        head = self._table_head(name)
        if head is None:
            return False
        if self.physical.get(head.job) is not None or head.taken:
            return False
        if self._table_item_is_pending(head.job):
            return False
        if self._shared_attempt_live(head):
            return False
        return not self._device_blocked_for_shared(device)

    def _device_blocked_for_shared(self, device):
        """Whether an earlier command may still be sitting in this printer.

        A machine whose ordinary/raster/kit command is still held before
        output, or whose print acknowledgement is missing so the sheet may
        still emerge, cannot supply the shared slot. As soon as the sheet
        appears in either paper book (or the fixture restarts, clearing the
        attempt) the machine is eligible again.
        """
        for job in self.jobs.values():
            if job.shared or job.target != device.name:
                continue
            if job.in_flight:
                return True
            if job.state == "uncertain" and job.job not in self.physical:
                return True
        return False

    def choose_shared(self):
        """Pick the shared job that should physically enter a free table now.

        Each machine offers its own oldest waiting shared job; the two offers
        compete by their original submission order. A machine stopped in an
        earlier command (a held gate before output or a stranded print
        acknowledgement) simply has no offer, so it can never occupy a free
        table. Returns the chosen Job or None.
        """
        if self.table_socket is None or not self.dual:
            return None
        table = self._table
        if table is None or table.get("item") is not None:
            return None
        offers = []
        for name in self.order:
            if not self._shared_head_free(name):
                continue
            head = self._table_head(name)
            if head is not None:
                offers.append(head)
        if not offers:
            return None
        offers.sort(key=lambda job: job.seq)
        return offers[0]

    def _promote_shared(self):
        """Have a free table admit the chosen shared sheet.

        Called on every table snapshot while there is a free slot, so a
        promotion happens within a couple of table health intervals of the
        submission (or of the slot emptying).
        """
        job = self.choose_shared()
        if job is None:
            return
        if job.job in self._table_tasks or self._placement_busy:
            # Only one placement may compete for the one slot at a time.
            return
        self._placement_busy = True
        self._table_tasks[job.job] = "starting"
        task = asyncio.create_task(self._table_place(job))
        self._table_tasks[job.job] = task
        task.add_done_callback(
            lambda _done, key=job.job: self._drop_placement(key))

    def _drop_table_task(self, job_id):
        self._table_tasks.pop(job_id, None)

    def _drop_placement(self, job_id):
        self._table_tasks.pop(job_id, None)
        self._placement_busy = False

    async def _table_place(self, job):
        device = self.devices[job.target]
        if self._shared_attempt_live(job):
            # This printer process may still hold an earlier shared attempt
            # for the job; never send a second one into the same process.
            return
        job.attempts += 1
        token = f"a{job.attempts}"
        job.in_flight = True
        job.state = "printing"
        job.last_attempt_gen = device.generation
        reply = await self._call(device.socket,
                                 {"op": "print", "job": job.job,
                                  "label": job.label_text,
                                  "token": token, "shared": True},
                                 timeout=max(self.timeout, 3.0))
        job.in_flight = False
        if job.taken or job.state == "printed" or job.job in self.physical:
            return
        if (isinstance(reply, dict) and reply.get("ok") is True
                and reply.get("job") == job.job
                and reply.get("printer") == device.name
                and type(reply.get("sheet")) is int and reply["sheet"] > 0):
            self._observe_shared_placement(job, {
                "printer": reply["printer"], "sheet": reply["sheet"],
                "job": job.job, "label": job.label_text})
            return
        if isinstance(reply, dict) and reply.get("error") in (
                "table_unavailable", "duplicate", "bad_request", "canceled"):
            # Definitely not placed (or the attempt was neutralized): safe to
            # try again with a fresh token at the next free slot. (A canceled
            # token is terminal in the fixture, but a new token is a new
            # attempt and only real paper makes it terminal.)
            job.state = "queued"
            job.last_attempt_gen = -1
            return
        if isinstance(reply, dict):
            # A structured error this spool did not expect: treat it as a
            # failed attempt, not as an uncertain one that may still land.
            job.state = "queued"
            job.last_attempt_gen = -1
            return
        # Held or unanswered: the sheet may still land. The table snapshot
        # converges a real placement; otherwise the attempt is not retried
        # inside the same printer process (a restart clears the generation).
        job.state = "uncertain"

    def _observe_shared_placement(self, job, item):
        """The table admitted this sheet as the current physical item."""
        printer, sheet = item["printer"], item["sheet"]
        record = {"printer": printer, "sheet": sheet, "label": job.label_text}
        if job.job not in self.physical:
            self.physical[job.job] = record
        job.receipt = {"printer": printer, "sheet": sheet}
        self._finalize(job, {"printer": printer, "sheet": sheet})

    # --- shared take ------------------------------------------------------

    async def table_take(self, message):
        if not isinstance(message, dict) or set(message) != {
                "op", "job", "printer", "sheet", "collector"}:
            return error("bad_request")
        job_id, printer = message["job"], message["printer"]
        sheet, collector = message["sheet"], message["collector"]
        if not (identifier(job_id) and identifier(printer)
                and identifier(collector) and type(sheet) is int and sheet > 0):
            return error("bad_request")
        job = self.jobs.get(job_id)
        if job is None or not job.shared:
            return error("unknown_job")
        if job.receipt is None:
            # A sheet that is physically on the table is "in" already even
            # if the next health snapshot has not yet reached this spool.
            await self._refresh_table()
        if job.receipt is None:
            return error("not_ready")
        if job.receipt["printer"] != printer or job.receipt["sheet"] != sheet:
            return error("wrong_sheet")
        if job.collector is not None and job.collector != collector:
            return error("picked_up")
        # The first correct scan claims this one physical sheet. The removal
        # is performed exactly once in a background task, so a dropped
        # connection or a late reply can neither undo the success nor cause a
        # second removal; every retry of the winner awaits the same outcome.
        if job.collector is None:
            job.collector = collector
        result = {"ok": True, "job": job_id, "printer": printer,
                  "sheet": sheet, "collector": job.collector}
        return await asyncio.shield(self._take_future(job, result))

    def _take_future(self, job, result):
        future = self._take_futures.get(job.job)
        if future is None:
            future = asyncio.get_running_loop().create_future()
            self._take_futures[job.job] = future
            asyncio.create_task(self._run_take(job, result, future))
        return future

    async def _run_take(self, job, result, future):
        """Perform the one physical removal and settle every waiter."""
        printer, sheet = result["printer"], result["sheet"]
        token = f"t{job.seq}"
        reply = await self._call(self.table_socket, {
            "op": "take", "job": job.job, "printer": printer,
            "sheet": sheet, "collector": result["collector"],
            "token": token}, timeout=None)
        if reply is None:
            # No usable reply. Converge from the table's ledger / an
            # idempotent retry; never issue a second distinct removal.
            state = await self._table_call({"op": "state"}, timeout=None)
            if state is not None:
                self._table_scan(state)
            if not job.taken:
                retry = await self._table_call({
                    "op": "take", "job": job.job, "printer": printer,
                    "sheet": sheet, "collector": result["collector"],
                    "token": token}, timeout=None)
                if isinstance(retry, dict) and retry.get("ok") is True:
                    job.taken = True
                    job.take_result = dict(result)
            if not job.taken:
                # The removal is not known to have happened; release the
                # claim so the sheet can be scanned again.
                job.collector = None
                self._take_futures.pop(job.job, None)
                if not future.done():
                    future.set_result(error("not_ready"))
                return
        else:
            job.taken = True
            if job.take_result is None:
                job.take_result = dict(result)
        if job.take_result is None:
            job.take_result = dict(result)
        if not future.done():
            future.set_result(dict(job.take_result))
        await self._refresh_table()
        self._promote_shared()

    async def _refresh_table(self):
        reply = await self._table_call({"op": "state"})
        if reply is not None:
            self._table_scan(reply)

    # --- table observation ------------------------------------------------

    async def _call(self, path, message, timeout=None):
        try:
            return await asyncio.wait_for(
                exchange(path, message),
                timeout if timeout is not None else self.timeout)
        except (OSError, TimeoutError, ProtocolError):
            return None

    async def _table_call(self, message, timeout=None):
        return await self._call(self.table_socket, message, timeout)

    def _table_scan(self, snapshot):
        if not isinstance(snapshot, dict) or snapshot.get("ok") is not True:
            return
        self._table = snapshot
        item = snapshot.get("item")
        if isinstance(item, dict):
            self._observe_table_item(item)
        ledger = snapshot.get("ledger") or {}
        if isinstance(ledger, dict):
            for job_id, entry in ledger.items():
                job = self.jobs.get(job_id)
                if job is None or not job.shared or not isinstance(entry, dict):
                    continue
                self._observe_table_take(job, entry)
        self._promote_shared()

    def _observe_table_item(self, item):
        job_id = item.get("job")
        if not identifier(job_id):
            return
        job = self.jobs.get(job_id)
        if job is None or not job.shared:
            return
        if job.taken:
            return
        if job.state == "printed" and job.receipt is not None:
            return
        if job.job in self.physical and job.receipt is not None:
            return
        self._observe_shared_placement(job, item)

    def _observe_table_take(self, job, entry):
        printer, sheet = entry.get("printer"), entry.get("sheet")
        if not identifier(printer) or type(sheet) is not int or sheet <= 0:
            return
        if job.receipt is None:
            # The ledger proves the sheet was admitted and then removed.
            self._observe_shared_placement(
                job, {"printer": printer, "sheet": sheet, "job": job.job,
                      "label": job.label_text})
        job.taken = True
        collector = entry.get("collector")
        if isinstance(collector, str):
            if job.collector is None:
                job.collector = collector
        if job.take_result is None and job.collector is not None:
            job.take_result = {"ok": True, "job": job.job, "printer": printer,
                               "sheet": sheet, "collector": job.collector}

    async def _table_health_loop(self):
        while not self._shutdown.is_set():
            await asyncio.sleep(TABLE_HEALTH_INTERVAL)
            reply = await self._table_call({"op": "state"},
                                           timeout=TABLE_HEALTH_INTERVAL)
            if reply is not None:
                self._table_scan(reply)
            else:
                self._table = None
            await self._refresh_devices()

    # ------------------------------------------------------------------ devices

    async def _refresh_devices(self):
        for device in self.devices.values():
            reachable = await self._probe(device)
            if reachable and not device.online:
                self._mark_online(device)
            elif not reachable and device.online:
                device.online = False

    async def _relay_chunk(self, upload, chunk, seq):
        payload = base64.b64encode(chunk).decode("ascii")
        for name in self.order:
            device = self.devices[name]
            if device.raster_width is None:
                # Text-only fixture: no raster staging session.
                continue
            state = upload.relays.get(name)
            if state is None:
                state = {"opened": False, "dead": False}
                upload.relays[name] = state
            if state["dead"]:
                continue
            try:
                if not state["opened"]:
                    reply = await asyncio.wait_for(
                        exchange(device.socket,
                                 {"op": "raster_open", "sid": upload.sid}),
                        self.timeout,
                    )
                    if not (isinstance(reply, dict) and reply.get("ok") is True):
                        state["dead"] = True
                        continue
                    state["opened"] = True
                reply = await asyncio.wait_for(
                    exchange(device.socket, {
                        "op": "raster_data", "sid": upload.sid,
                        "seq": seq, "data": payload,
                    }),
                    self.timeout,
                )
                if not (isinstance(reply, dict) and reply.get("ok") is True):
                    state["dead"] = True
            except (OSError, TimeoutError, ProtocolError):
                state["dead"] = True

    async def _stream_raster(self, device, sid, raw):
        """Re-stream a complete LR1 image to one device (recovery path)."""
        try:
            reply = await asyncio.wait_for(
                exchange(device.socket, {"op": "raster_open", "sid": sid}),
                self.timeout)
            if not (isinstance(reply, dict) and reply.get("ok") is True):
                return False
            seq = 0
            for offset in range(0, len(raw), CHUNK_MAX):
                seq += 1
                piece = raw[offset:offset + CHUNK_MAX]
                reply = await asyncio.wait_for(
                    exchange(device.socket, {
                        "op": "raster_data", "sid": sid, "seq": seq,
                        "data": base64.b64encode(piece).decode("ascii"),
                    }),
                    self.timeout,
                )
                if not (isinstance(reply, dict) and reply.get("ok") is True):
                    return False
            return True
        except (OSError, TimeoutError, ProtocolError):
            return False

    def _orientation_fits(self, device, raster, orientation, column_black=None):
        if orientation == "none":
            return (raster.width <= device.raster_width
                    and max(raster.row_black) <= device.raster_black)
        # Clockwise 90 degrees: output line width is the source height and
        # each printed line is one source column's black count.
        if raster.height > device.raster_width:
            return False
        if column_black is None:
            column_black = column_black_counts(
                raster.packed_rows, raster.width, raster.height)
        return max(column_black) <= device.raster_black

    def _select_raster_device(self, raster):
        """Pick the qualifying device/orientation per the brief's priority.

        The current ``switch``-selected machine is tried first; within a
        machine the original orientation is preferred over clockwise rotation.
        Remaining machines follow registration order. Returns
        ``(printer_name, orientation)`` or ``None``.
        """
        current = self.devices.get(self.device) if self.device else None
        ordered = []
        if current is not None:
            ordered.append(current)
        ordered.extend(device for name, device in self.devices.items()
                       if current is None or name != current.name)
        column_black = None
        for device in ordered:
            if not device.online or device.raster_width is None \
                    or device.raster_black is None:
                continue
            if self._orientation_fits(device, raster, "none"):
                return device.name, "none"
            if column_black is None:
                column_black = column_black_counts(
                    raster.packed_rows, raster.width, raster.height)
            if self._orientation_fits(device, raster, "cw", column_black):
                return device.name, "cw"
        return None

    # ------------------------------------------------------------------ kits

    def _pending_kit(self):
        for kit in self.kits.values():
            if kit.state == "pending":
                return kit
        return None

    def _valid_parts(self, parts):
        if not isinstance(parts, list) or not MIN_KIT_PARTS <= len(parts) <= MAX_KIT_PARTS:
            return False
        if not all(isinstance(part, dict) and set(part) == {"job", "label"}
                   for part in parts):
            return False
        job_ids = [part["job"] for part in parts]
        if not all(identifier(job_id) for job_id in job_ids):
            return False
        if not all(label(part["label"]) for part in parts):
            return False
        return len(set(job_ids)) == len(job_ids)

    def kit_submit(self, message):
        if set(message) != {"op", "kit", "parts"}:
            return error("bad_request")
        kit_id, parts = message["kit"], message["parts"]
        if not identifier(kit_id) or not self._valid_parts(parts):
            return error("bad_request")
        ordered = tuple((part["job"], part["label"]) for part in parts)
        existing = self.kits.get(kit_id)
        if existing is not None:
            # Same kit number and identical ordered content is a pure retry.
            if tuple(existing.parts()) == ordered:
                return existing.response()
            return error("job_conflict")
        # Members share the ordinary job identity space.
        for job_id, label_text in ordered:
            job = self.jobs.get(job_id)
            if job is not None and job.label != label_text:
                return error("job_conflict")
        if any(self.jobs.get(job_id) is not None for job_id, _ in ordered):
            return error("job_conflict")
        if self._pending_kit() is not None:
            # At most one unfinished kit at a time; everything or nothing.
            return error("queue_full")
        if self.active + len(ordered) > MAX_ACTIVE \
                or len(self.jobs) + len(ordered) > MAX_JOBS:
            return error("queue_full")
        kit = Kit(kit_id, [job_id for job_id, _ in ordered],
                  {job_id: label_text for job_id, label_text in ordered},
                  self.device)
        self.kits[kit_id] = kit
        # All-or-nothing admission: register and enqueue the members together.
        for job_id, label_text in ordered:
            job = Job(job_id, label_text, target=self.device, kit=kit_id)
            self.jobs[job_id] = job
            self.active += 1
            self._enqueue(job)
        return kit.response()

    def kit_status(self, kit_id):
        if not identifier(kit_id):
            return error("bad_request")
        kit = self.kits.get(kit_id)
        if kit is None:
            return error("unknown_kit")
        return kit.response()

    def kit_pickup(self, message):
        kit_id, printer = message["kit"], message["printer"]
        first, count, collector = message["first"], message["count"], message["collector"]
        if not (identifier(kit_id) and identifier(printer) and identifier(collector)
                and type(first) is int and first > 0
                and type(count) is int and count > 0):
            return error("bad_request")
        kit = self.kits.get(kit_id)
        if kit is None:
            return error("unknown_kit")
        if kit.state != "printed" or kit.receipt is None:
            return error("not_ready")
        receipt = kit.receipt
        if receipt["printer"] != printer or receipt["first"] != first \
                or receipt["count"] != count:
            return error("wrong_sheet")
        if kit.collector is None:
            kit.collector = collector
        elif kit.collector != collector:
            return error("picked_up")
        # The winning collector's exact retry reproduces the same receipt.
        return {
            "ok": True,
            "kit": kit_id,
            "printer": printer,
            "first": first,
            "count": count,
            "collector": kit.collector,
        }

    # ------------------------------------------------------------------ rush

    def _device_has_pending(self, device):
        for job in self.jobs.values():
            if job.target == device.name and job.job not in self.physical \
                    and job.state != "printed":
                return True
        return False

    def _rush_target(self):
        other = next(name for name in self.order if name != self.device)
        target = self.devices[other]
        if target.online and not self._device_has_pending(target):
            return other
        return self.device

    # ------------------------------------------------------------------ switch

    async def switch(self, printer):
        if not identifier(printer) or printer not in self.devices:
            return error("bad_request")
        target = self.devices[printer]
        if not await self._probe(target):
            # The original dispatch target stays in place.
            return error("printer_unavailable")
        if target.generation == 0:
            self._mark_online(target)
        if printer == self.device:
            return {"ok": True, "printer": printer}
        old_device = self.devices[self.device]
        self.device = printer
        # A pending kit follows the bench but never splits across machines.
        kit = self._pending_kit()
        if kit is not None and kit.printer == old_device.name:
            await self._migrate_kit(kit, old_device, target)
        for job in list(self.jobs.values()):
            if job.kit is not None or job.raster is not None or job.shared \
                    or job.state == "printed" or job.state == "canceled" \
                    or self._rework_job_blocked(job) or job.job in self.physical:
                # A raster job's device and orientation were fixed at
                # raster_end and a later switch never moves it. Rework-chain
                # jobs stay on their evidence/designated machines and are
                # never migrated, canceled or reprinted by a switch.
                continue
            if job.target != old_device.name:
                continue
            if job.in_flight:
                # The old process still holds this command. Cancellation is
                # served on a separate connection and never waits for the
                # stuck print gate, so it does not block new dispatch work.
                if not await self._cancel(old_device, job):
                    # The old process cannot be told to cancel. Leave the job
                    # on the old device rather than risk a second sheet.
                    job.state = "uncertain"
                    continue
                job.in_flight = False
            job.target = printer
            self._offer(target, job)
        self._save_rework_state()
        return {"ok": True, "printer": printer}

    async def _migrate_kit(self, kit, old_device, target):
        # Cancel anything the old printer process still holds for the kit.
        # If even one held command cannot be neutralized the whole kit stays
        # on the old machine: moving the other members would risk a split kit
        # or a duplicate sheet once the stuck gate releases.
        for job_id in kit.members:
            job = self.jobs[job_id]
            if job.in_flight and not await self._cancel(old_device, job):
                # The held command cannot be neutralized, so the whole kit
                # stays on the old machine rather than risk a split or a
                # duplicate sheet. Reoffer it there: if the gate later releases
                # the paper appears and the journal converges it, otherwise a
                # process restart reprints with a fresh token.
                job.state = "uncertain"
                kit.printer = old_device.name
                for member_id in kit.members:
                    member = self.jobs[member_id]
                    member.target = old_device.name
                    member.last_attempt_gen = -1
                    old_device.offered.discard(member_id)
                    self._offer(old_device, member)
                return
            job.in_flight = False
        produced = [job_id for job_id in kit.members if job_id in self.physical]
        if produced:
            # Void the partial prefix on the old journal before reprinting the
            # whole kit on the new machine. A kit carries at most one spoiled
            # prefix, so a later void replaces the earlier slot instead of
            # accumulating a second range.
            first = self.physical[produced[0]]["sheet"]
            count = len(produced)
            kit.spoiled = [{"printer": old_device.name,
                            "first": first, "count": count}]
            for job_id in produced:
                del self.physical[job_id]
                member = self.jobs[job_id]
                member.receipt = None
                member.state = "queued"
                member.accounted = False
        # Reprint the whole ordered set from the beginning on the new printer.
        # The cancellation above proved the old printer's commands are dead, so
        # the new printer process starts a fresh attempt generation. Force the
        # reoffer: a member may still sit in the target's offered set from an
        # earlier pass, and the dedupe guard would otherwise strand the kit.
        kit.printer = target.name
        for job_id in kit.members:
            member = self.jobs[job_id]
            member.target = target.name
            member.state = "queued"
            member.last_attempt_gen = -1
            target.offered.discard(member.job)
            self._offer(target, member)

    # ------------------------------------------------------------------ pickup

    def pickup(self, message):
        job_id, printer = message["job"], message["printer"]
        sheet, collector = message["sheet"], message["collector"]
        if not (identifier(job_id) and identifier(printer)
                and identifier(collector) and type(sheet) is int and sheet > 0):
            return error("bad_request")
        job = self.jobs.get(job_id)
        if job is None:
            return error("unknown_job")
        if job.kit is not None:
            # Kit members, their loose sheets and spoiled prefixes can never
            # be collected through the single-sheet entrance.
            return error("kit_only")
        if job.shared:
            # A shared-table sheet is handed over only through table_take.
            return error("table_only")
        if self.rework_store is not None and job_id in self.reworks:
            # A rework original's physical sheet is locked: it must be swept
            # back through rework_return (or proven never printed) before the
            # corrected sheet is released. The old paper can never be handed
            # to a collector through the original pickup entrance.
            return error("rework_locked")
        record = self.physical.get(job_id)
        if record is None:
            return error("not_ready")
        if record["printer"] != printer or record["sheet"] != sheet:
            return error("wrong_sheet")
        if job.collector is None:
            # First valid scan wins; a failed wrong-sheet scan never reserves.
            job.collector = collector
            if job.state != "printed":
                self._finalize(job, {"printer": record["printer"], "sheet": record["sheet"]})
            self._save_rework_state()
        elif job.collector != collector:
            return error("picked_up")
        return {
            "ok": True,
            "job": job_id,
            "printer": printer,
            "sheet": sheet,
            "collector": job.collector,
        }

    # ------------------------------------------------------------------ paper handover

    async def _paper_request(self, message, operation):
        if not isinstance(message, dict):
            return error("bad_request")
        printer = message.get("printer")
        # An unconfigured or malformed printer is always bad_request; batch
        # lookup errors only apply to a printer this spool actually manages.
        if not identifier(printer) or printer not in self.devices:
            return error("bad_request")
        device = self.devices[printer]
        state = self.paper_store.ensure_printer(printer)
        if operation == "paper_close":
            return self.paper_close(message, printer, device, state)
        if operation == "paper_page":
            return self.paper_page(message, printer, device, state)
        if operation == "paper_ack":
            return self.paper_ack(message, printer, state)
        return await self.paper_reclaim(message, printer, device, state)

    @staticmethod
    def _is_int(value):
        # bool is a subclass of int but is not a valid sheet/page number.
        return type(value) is int

    def paper_close(self, message, printer, device, state):
        keys = set(message)
        has_batch = "batch" in message
        if keys != {"op", "printer", "batch", "through"} and \
                keys != {"op", "printer", "through"}:
            return error("bad_request")
        through = message.get("through")
        if not self._is_int(through):
            return error("bad_request")
        batch_id = message.get("batch") if has_batch else None
        if has_batch and not identifier(batch_id):
            return error("bad_request")

        # An exact retry of a known close (same batch id and endpoint) returns
        # the original bill, including across a sudden restart. A reused batch
        # id with a different endpoint is a conflict.
        if batch_id is not None:
            known = self.paper_store.find(printer, batch_id, state)
            if known is not None:
                _location, record = known
                if record["through"] == through:
                    return self.paper_store.bill(record)
                return error("batch_conflict")
        else:
            # Server-assigned id: a repeated parameter-only close while the
            # same batch is open is the same sealing request.
            open_batch = state["open"]
            if open_batch is not None and open_batch["through"] == through:
                return self.paper_store.bill(open_batch)
            state["seq"] += 1
            batch_id = f"pb{state['seq']:04d}"

        # At most one unreclaimed batch per printer.
        if state["open"] is not None:
            return error("batch_conflict")

        first = state["reclaimed_through"] + 1
        count = through - first + 1
        if not (1 <= count <= BATCH_MAX_SHEETS):
            return error("bad_request")

        # Paper numbers come from the physical journal; every sheet of the
        # frozen span must really exist there (including records whose device
        # acknowledgement is still stranded).
        rows = read_journal(device.paper)
        sheets = {row.get("sheet") for row in rows}
        if through not in sheets or any(sheet not in sheets
                                        for sheet in range(first, through + 1)):
            return error("bad_request")
        frozen = [row for row in rows if first <= row.get("sheet", 0) <= through]
        if len(frozen) != count or any(
                not isinstance(row, dict) or row.get("printer") != printer
                or not identifier(row.get("job"))
                or not isinstance(row.get("label"), str)
                for row in frozen):
            return error("bad_request")

        record = {
            "batch": batch_id,
            "printer": printer,
            "first": first,
            "through": through,
            "sha256": batch_sha256(frozen),
            "state": "frozen",
        }
        state["open"] = record
        self.paper_store.persist()
        return self.paper_store.bill(record)

    def paper_page(self, message, printer, device, state):
        if set(message) != {"op", "printer", "batch", "after"}:
            return error("bad_request")
        batch_id, after = message.get("batch"), message.get("after")
        if not identifier(batch_id) or not self._is_int(after):
            return error("bad_request")
        known = self.paper_store.find(printer, batch_id, state)
        if known is None:
            return error("unknown_batch")
        location, batch = known
        if location == "last":
            # The batch's local prefix was already cleared.
            return error("retired_batch")
        first, through = batch["first"], batch["through"]
        if after < first - 1 or after > through:
            return error("bad_request")
        rows = read_journal(device.paper)
        picked = [row for row in rows
                  if self._is_int(row.get("sheet"))
                  and after < row["sheet"] <= through]
        picked.sort(key=lambda row: row["sheet"])
        picked = picked[:PAGE_SIZE]
        return {
            "ok": True,
            "rows": [
                {"printer": row["printer"], "sheet": row["sheet"],
                 "job": row["job"], "label": row["label"]}
                for row in picked
            ],
        }

    def paper_ack(self, message, printer, state):
        if set(message) != {"op", "printer", "batch", "sha256"}:
            return error("bad_request")
        batch_id, digest = message.get("batch"), message.get("sha256")
        if not identifier(batch_id) or not isinstance(digest, str) \
                or DIGEST_RE.fullmatch(digest) is None:
            return error("bad_request")
        known = self.paper_store.find(printer, batch_id, state)
        if known is None:
            return error("unknown_batch")
        _location, batch = known
        # Only the one whole-batch digest for this printer/batch is accepted.
        if digest.lower() != batch["sha256"]:
            return error("wrong_digest")
        if batch.get("state") != "acked":
            batch["state"] = "acked"
            self.paper_store.persist()
        return self.paper_store.bill(batch)

    async def paper_reclaim(self, message, printer, device, state):
        keys = set(message)
        if keys != {"op", "printer", "batch"} and \
                keys != {"op", "printer", "batch", "hold_after"}:
            return error("bad_request")
        batch_id = message.get("batch")
        hold_after = message.get("hold_after", False)
        if not identifier(batch_id) or type(hold_after) is not bool:
            return error("bad_request")
        known = self.paper_store.find(printer, batch_id, state)
        if known is None:
            return error("unknown_batch")
        location, batch = known
        if location == "last":
            # Exact reclaim retry after the response was lost or the spool was
            # restarted: the prefix is already gone and the echo is stable.
            return self.paper_store.echo(batch)
        if batch.get("state") != "acked":
            return error("ack_required")

        # Remove only this confirmed batch's prefix. Later sheets (and any
        # output produced while the batch was open) are untouched. The
        # journal keeps its original NDJSON format at the same path.
        rewrite_journal_prefix_removed(device.paper, batch["through"])
        self._resync_paper_watch(device)

        state["reclaimed_through"] = batch["through"]
        batch["state"] = "reclaimed"
        state["last"] = batch
        state["open"] = None
        self.paper_store.persist()
        reply = self.paper_store.echo(batch)

        if hold_after:
            # Simulate a lost response: the local prefix is already cleared
            # and durable, but this connection's reply is withheld until the
            # service exits. Every other connection is served normally because
            # this handler only awaits and never touches the printer gate.
            await asyncio.Event().wait()
        return reply

    def _resync_paper_watch(self, device):
        # The reclaim rewrite replaced the journal file. Force the watcher to
        # re-read from the new beginning and re-anchor its sheet sequence at
        # the first retained record. Asyncio runs this synchronously between
        # the watcher's poll iterations, so no read can race the replace.
        device.seen = 0
        device.buffer = b""
        device.next_sheet = None

    # ------------------------------------------------------------------ helpers

    def _enqueue(self, job):
        if self.dual:
            self._offer(self.devices[job.target], job)
        else:
            self._single_queue.put_nowait(job)

    def _offer(self, device, job):
        if job.job not in device.offered:
            device.offered.add(job.job)
            device.queue.put_nowait(job)

    async def _cancel(self, device, job):
        token = f"a{job.attempts}" if job.attempts else None
        message = {"op": "cancel", "job": job.job}
        if token is not None:
            message["token"] = token
        try:
            reply = await asyncio.wait_for(exchange(device.socket, message),
                                           self.timeout)
        except (OSError, TimeoutError, ProtocolError):
            return False
        return isinstance(reply, dict) and reply.get("ok") is True

    async def _probe(self, device):
        try:
            reply = await asyncio.wait_for(exchange(device.socket, {"op": "health"}),
                                           self.timeout)
        except (OSError, TimeoutError, ProtocolError):
            return False
        reachable = (
            isinstance(reply, dict) and reply.get("ok") is True
            and (not self.dual or reply.get("printer") == device.name)
        )
        if reachable:
            width = reply.get("raster_width")
            black = reply.get("raster_black")
            if type(width) is int and type(black) is int \
                    and 1 <= width <= 4096 and 0 <= black <= width:
                device.raster_width = width
                device.raster_black = black
            else:
                # Text-only fixture (or a process restarted without flags).
                device.raster_width = None
                device.raster_black = None
        return reachable

    def _rework_job_blocked(self, job):
        """True when a rework-chain job must never be sent to a printer now.

        Rework originals are locked for the whole chain. A replacement is
        reserved at rework_begin but stays unprintable until its rework
        record is released (old paper scanned back, or the original proven
        never to have printed).
        """
        if job.rework_role == "original":
            return True
        if job.rework_role == "replacement":
            record = self.reworks.get(job.rework_link) if job.rework_link else None
            return record is None or not record.get("released")
        return False

    def _mark_online(self, device):
        device.generation += 1
        device.online = True
        if not self.dual:
            return
        # A new process on the same socket and paper owns the journal again.
        # Every command the old process held is gone, so clear the in-flight
        # flag and reoffer the still-pending jobs assigned to it. Jobs whose
        # paper has already appeared are skipped by the worker. A kit keeps its
        # partial prefix on the original journal: the restarted process simply
        # continues the same ordered set, so the completed kit is still one
        # continuous, tearable range.
            for kit in self.kits.values():
                if kit.state == "pending" and kit.printer == device.name:
                    for job_id in kit.members:
                        self.jobs[job_id].last_attempt_gen = -1
        if self.table_socket is not None:
            for job in self.jobs.values():
                if not job.shared or job.taken or job.job in self.physical:
                    continue
                # A restarted printer process no longer holds the old shared
                # attempt; it can be placed again with a fresh token. The
                # table's idempotent guard prevents a duplicate physical sheet.
                job.in_flight = False
                job.state = "queued"
        for job in self.jobs.values():
            if job.shared:
                continue
            if job.state == "printed" or job.state == "canceled" \
                    or job.job in self.physical or self._rework_job_blocked(job):
                # Rework originals are locked forever and unreleased
                # corrections stay queued; released corrections are ordinary
                # pending jobs and are reoffered to their fixed printer.
                continue
            if job.target == device.name:
                job.in_flight = False
                self._offer(device, job)

    def _finalize(self, job, receipt):
        if job.state == "printed":
            return
        job.state = "printed"
        job.receipt = dict(receipt)
        job.in_flight = False
        if job.raster is not None:
            # The image has a physical sheet now; the retained bytes are only
            # needed for a restart re-stream of a still-pending attempt.
            job.raster.raw = None
        if job.job not in self.physical:
            # A successful device reply is emitted only after the fixture has
            # fsynced the journal record, so the receipt is itself a physical
            # sheet claim. Index it now: the paper watcher later confirms the
            # same (printer, sheet), and a reclaim may have removed the row
            # from the journal before the watcher's next scan.
            self.physical[job.job] = {
                "printer": receipt["printer"],
                "sheet": receipt["sheet"],
                "label": job.label_text,
            }
        if not job.accounted:
            job.accounted = True
            if job.kit is None:
                # Kit members keep their active slots until the whole kit is
                # delivered, so an unfinished kit always counts against the
                # pending-work limit.
                self.active -= 1
        if job.kit is not None:
            self._maybe_complete_kit(self.kits[job.kit])
        # A verified receipt (device ack or paper-watcher convergence) is a
        # durable physical claim in rework mode: a later SIGKILL/restart must
        # not reoffer the job and risk a second sheet.
        self._save_rework_state()

    def _maybe_complete_kit(self, kit):
        if kit.state == "printed":
            return
        records = [self.physical.get(job_id) for job_id in kit.members]
        if any(record is None for record in records):
            return
        printer = records[0]["printer"]
        if any(record["printer"] != printer for record in records):
            raise RuntimeError(f"kit {kit.kit} split across printers")
        sheets = [record["sheet"] for record in records]
        # The worker drains a kit inline, so its sheets must be contiguous in
        # submission order on the one journal. Anything else is a fatal paper
        # inconsistency rather than a silently broken kit.
        if sheets != list(range(sheets[0], sheets[0] + len(sheets))):
            raise RuntimeError(f"kit {kit.kit} is not a contiguous sheet range")
        kit.state = "printed"
        kit.receipt = {"printer": printer, "first": sheets[0], "count": len(sheets)}
        for job_id in kit.members:
            member = self.jobs[job_id]
            if member.accounted:
                self.active -= 1
                member.accounted = False

    # ------------------------------------------------------------------ workers

    async def _single_worker(self):
        while True:
            job = await self._single_queue.get()
            job.state = "printing"
            try:
                reply = await asyncio.wait_for(
                    exchange(self.initial_path,
                             {"op": "print", "job": job.job, "label": job.label}),
                    self.timeout,
                )
            except (OSError, TimeoutError, ProtocolError):
                reply = None
            if (
                reply and reply.get("ok") is True and reply.get("job") == job.job
                and identifier(reply.get("printer")) and type(reply.get("sheet")) is int
                and reply["sheet"] > 0
            ):
                self._finalize(job, {"printer": reply["printer"], "sheet": reply["sheet"]})
            else:
                job.state = "uncertain"
            if not job.accounted:
                job.accounted = True
                self.active -= 1

    async def _print_attempt(self, device, job):
        """One device command. Returns without raising; state converges via
        the paper watcher when an acknowledgement is lost after output."""
        job.attempts += 1
        token = f"a{job.attempts}"
        job.in_flight = True
        job.last_attempt_gen = device.generation
        if job.state == "queued":
            job.state = "printing"
        try:
            reply = await asyncio.wait_for(
                exchange(device.socket, {
                    "op": "print", "job": job.job, "label": job.label, "token": token,
                }),
                self.timeout,
            )
        except (OSError, TimeoutError, ProtocolError):
            reply = None
        job.in_flight = False
        if job.state == "printed" or job.job in self.physical:
            return
        if (
            reply and reply.get("ok") is True and reply.get("job") == job.job
            and reply.get("printer") == device.name
            and type(reply.get("sheet")) is int and reply["sheet"] > 0
        ):
            self._finalize(job, {"printer": reply["printer"], "sheet": reply["sheet"]})
        else:
            # Uncertain: the command may still produce paper later (a held
            # gate or a dropped acknowledgement). Never retry this attempt;
            # a process restart or a later switch reoffers with a new token.
            job.state = "uncertain"

    async def _raster_exchange(self, device, job_id, token, sid, orientation):
        return await asyncio.wait_for(
            exchange(device.socket, {
                "op": "raster_print", "job": job_id, "token": token,
                "sid": sid, "orientation": orientation,
            }),
            RASTER_COMMAND_TIMEOUT,
        )

    async def _raster_attempt(self, device, job):
        """Commit a staged LR1 raster to its fixed device/orientation.

        The bulk was streamed to the fixture while the station uploaded, so
        the commit is a small control message. If the staging session is
        missing (the fixture process restarted), re-stream the retained image
        once under a fresh session and retry the same attempt token.
        """
        info = job.raster
        job.attempts += 1
        token = f"a{job.attempts}"
        job.in_flight = True
        job.last_attempt_gen = device.generation
        if job.state == "queued":
            job.state = "printing"
        reply = None
        try:
            reply = await self._raster_exchange(
                device, job.job, token, info.sid, info.orientation)
            # A missing or incomplete staging session (fixture restart or a
            # dropped relay slice) is healed by re-streaming the retained
            # image once under a fresh session and retrying the same token.
            if isinstance(reply, dict) and reply.get("error") in (
                    "no_raster_session", "bad_raster") and info.raw is not None:
                new_sid = uuid.uuid4().hex
                if await self._stream_raster(device, new_sid, info.raw):
                    info.sid = new_sid
                    reply = await self._raster_exchange(
                        device, job.job, token, new_sid, info.orientation)
        except (OSError, TimeoutError, ProtocolError):
            reply = None
        job.in_flight = False
        if job.state == "printed" or job.job in self.physical:
            return
        if (
            reply and reply.get("ok") is True and reply.get("job") == job.job
            and reply.get("printer") == device.name
            and type(reply.get("sheet")) is int and reply["sheet"] > 0
        ):
            self._finalize(job, {"printer": reply["printer"], "sheet": reply["sheet"]})
        else:
            # Same convergence rule as text jobs: a held gate or lost ack is
            # reconciled by the paper watcher; this attempt is never retried
            # inside the same fixture generation.
            job.state = "uncertain"

    async def _drain_kit(self, device, anchor):
        # Drive the whole ordered kit through this one worker before any
        # ordinary queued job, which is what makes its paper range contiguous.
        kit = self.kits[anchor.kit]
        if kit.printer != device.name or device.draining_kit == kit.kit:
            # Another queued anchor already owns this kit's drain.
            return
        device.draining_kit = kit.kit
        try:
            for job_id in kit.members:
                job = self.jobs[job_id]
                if job.state == "printed" or job.job in self.physical:
                    continue
                if job.target != device.name or not device.online:
                    # Ownership moved or the device vanished. Restart or switch
                    # reoffers the remaining members.
                    return
                if job.last_attempt_gen == device.generation:
                    # This printer process already received a command for this
                    # member that may still eject paper. Never retry it here; a
                    # restarted process (new generation) is offered the member.
                    return
                await self._print_attempt(device, job)
                if job.state != "printed" and job.job not in self.physical:
                    # The held or unanswered command blocks the kit until either
                    # the paper appears (the watcher converges it) or the
                    # printer process is restarted and reoffers the members.
                    return
        finally:
            device.draining_kit = None

    async def _device_worker(self, device):
        while not self._shutdown.is_set():
            job = await device.queue.get()
            device.offered.discard(job.job)
            if job.state == "printed" or job.job in self.physical:
                continue
            if job.shared:
                # A shared job is placed only by the table scheduler.
                continue
            if job.state == "canceled" or self._rework_job_blocked(job):
                # Locked rework originals and unreleased corrections are never
                # sent to a printer, even if a stale queue entry reaches a worker.
                continue
            if job.target != device.name or not device.online:
                # Ownership moved, or the device went away before we could
                # print. Recovery or a later switch reoffers the job.
                continue
            if job.kit is not None:
                await self._drain_kit(device, job)
            elif job.raster is not None:
                await self._raster_attempt(device, job)
            else:
                await self._print_attempt(device, job)

    async def _supervise(self):
        while not self._shutdown.is_set():
            await asyncio.sleep(WATCH_INTERVAL)
            await self._refresh_devices()

    # ------------------------------------------------------------------ paper

    def _absorb_record(self, device, record):
        job_id, label_text = record.get("job"), record.get("label")
        if not identifier(job_id) or not isinstance(label_text, str):
            raise RuntimeError(f"unusable paper record on {device.name}")
        existing = self.physical.get(job_id)
        if existing is not None:
            if existing["printer"] != record["printer"] or existing["sheet"] != record["sheet"]:
                raise RuntimeError(f"job {job_id} produced more than one physical sheet")
            return
        job = self.jobs.get(job_id)
        self.physical[job_id] = {
            "printer": record["printer"],
            "sheet": record["sheet"],
            "label": label_text,
        }
        if job is not None and job.state != "printed":
            self._finalize(job, {"printer": record["printer"], "sheet": record["sheet"]})
        elif job is not None and job.kit is not None:
            # A late journal record for an already-printed member still has to
            # participate in the contiguous-range check for its kit.
            self._maybe_complete_kit(self.kits[job.kit])

    async def _watch_paper(self, device):
        path = device.paper
        while not path.exists() and not self._shutdown.is_set():
            await asyncio.sleep(WATCH_INTERVAL)
        if self._shutdown.is_set():
            return
        while not self._shutdown.is_set():
            try:
                with path.open("rb") as handle:
                    handle.seek(device.seen)
                    chunk = handle.read()
            except FileNotFoundError:
                await asyncio.sleep(WATCH_INTERVAL)
                continue
            device.seen += len(chunk)
            device.buffer += chunk
            while b"\n" in device.buffer:
                line, device.buffer = device.buffer.split(b"\n", 1)
                if not line.strip():
                    continue
                try:
                    record = json.loads(line.decode("utf-8"))
                except ValueError as exc:
                    raise RuntimeError(f"invalid paper record on {device.name}") from exc
                device.sheets += 1
                if not isinstance(record, dict):
                    raise RuntimeError(f"paper journal for {device.name} has a missing sheet")
                sheet = record.get("sheet")
                if device.next_sheet is None:
                    # First line of this file generation: a reclaimed journal
                    # is a contiguous suffix and may start above sheet one.
                    device.next_sheet = sheet
                if record.get("printer") != device.name or sheet != device.next_sheet:
                    raise RuntimeError(f"paper journal for {device.name} has a missing sheet")
                device.next_sheet += 1
                self._absorb_record(device, record)
            await asyncio.sleep(WATCH_INTERVAL)

    # ------------------------------------------------------------------ lifecycle

    @staticmethod
    def _clear_stale_socket(path):
        # A previous process that was killed could not unlink its listening
        # socket. Remove it only when nothing is accepting connections on it.
        if not os.path.lexists(path):
            return
        import socket as socket_module
        probe = socket_module.socket(socket_module.AF_UNIX, socket_module.SOCK_STREAM)
        try:
            probe.connect(str(path))
        except (ConnectionRefusedError, FileNotFoundError):
            os.unlink(path)
        finally:
            probe.close()

    async def run(self, socket_path):
        self._clear_stale_socket(socket_path)
        if self.dual:
            workers = [asyncio.create_task(self._device_worker(self.devices[name]))
                       for name in self.order]
            watchers = [asyncio.create_task(self._watch_paper(self.devices[name]))
                        for name in self.order]
            supervisor = asyncio.create_task(self._supervise())
            all_tasks = [*workers, *watchers, supervisor]
            if self.rework_store is not None:
                rework_loop = asyncio.create_task(self._rework_loop())
                all_tasks.append(rework_loop)
            if self.table_socket is not None:
                table_loop = asyncio.create_task(self._table_health_loop())
                all_tasks.append(table_loop)
            try:
                await serve(socket_path, self.request)
            finally:
                self._shutdown.set()
                for task in all_tasks:
                    task.cancel()
                await asyncio.gather(*all_tasks, return_exceptions=True)
        else:
            worker = asyncio.create_task(self._single_worker())
            try:
                await serve(socket_path, self.request)
            finally:
                worker.cancel()
                await asyncio.gather(worker, return_exceptions=True)


def load_devices(path, initial_socket):
    try:
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise argparse.ArgumentTypeError(f"cannot read --devices file: {exc}") from exc
    if not isinstance(raw, list) or len(raw) != 2:
        raise argparse.ArgumentTypeError("--devices must be a JSON array of exactly two devices")
    devices = []
    seen_names, seen_sockets, seen_papers = set(), set(), set()
    for entry in raw:
        if not isinstance(entry, dict) or set(entry) != {"printer", "socket", "paper"}:
            raise argparse.ArgumentTypeError("each device needs printer, socket and paper")
        name, socket_path, paper_path = entry["printer"], entry["socket"], entry["paper"]
        if not identifier(name) or not isinstance(socket_path, str) or not isinstance(paper_path, str):
            raise argparse.ArgumentTypeError("invalid device entry in --devices")
        if not socket_path.startswith("/") or not paper_path.startswith("/"):
            raise argparse.ArgumentTypeError("device socket and paper paths must be absolute")
        if name in seen_names or socket_path in seen_sockets or paper_path in seen_papers:
            raise argparse.ArgumentTypeError("devices must use distinct names, sockets and papers")
        seen_names.add(name)
        seen_sockets.add(socket_path)
        seen_papers.add(paper_path)
        devices.append({"printer": name, "socket": socket_path, "paper": paper_path})
    if initial_socket not in seen_sockets:
        raise argparse.ArgumentTypeError("--device socket must be one of the --devices entries")
    return devices


async def main(args):
    devices = args.devices if isinstance(args.devices, list) else None
    spool = Spool(args.device, args.ack_timeout, devices, args.paper_state,
                  args.rework_state, args.table_socket)
    await spool.run(args.socket)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", required=True)
    parser.add_argument("--device", required=True)
    parser.add_argument("--ack-timeout", type=float, default=2.0)
    parser.add_argument("--devices", default=None)
    parser.add_argument(
        "--paper-state", default=None,
        help="directory for durable shift-handover batch state (enables paper_close/page/ack/reclaim)",
    )
    parser.add_argument(
        "--rework-state", default=None,
        help="directory for durable rework state (enables rework_begin/status/return "
             "and cross-restart retention of ordinary text jobs and rework records)",
    )
    parser.add_argument(
        "--table-socket", default=None,
        help="shared outfeed table control socket (enables table_submit/table_take)",
    )
    args = parser.parse_args()
    if not math.isfinite(args.ack_timeout) or args.ack_timeout <= 0:
        parser.error("--ack-timeout must be finite and positive")
    if args.paper_state is not None and not args.devices:
        parser.error("--paper-state requires --devices (the two-machine spool)")
    if args.rework_state is not None and not args.devices:
        parser.error("--rework-state requires --devices (the two-machine spool)")
    if args.table_socket is not None and not args.devices:
        parser.error("--table-socket requires --devices (the two-machine spool)")
    if args.devices:
        try:
            args.devices = load_devices(args.devices, args.device)
        except argparse.ArgumentTypeError as exc:
            parser.error(str(exc))
    asyncio.run(main(args))
