"""Label spool for a local dispatch bench.

With a single ``--device`` it keeps the original one-FIFO-worker behavior.
With ``--devices`` it runs one worker per printer, supports online switching
and reconciles every job against the physical paper journals so that each
job ejects at most one sheet across both machines.
"""

import argparse
import asyncio
import json
import math
import os
from dataclasses import dataclass, field
from pathlib import Path

from wire import ProtocolError, exchange, identifier, label, serve


MAX_ACTIVE = 32
MAX_JOBS = 512
WATCH_INTERVAL = 0.02


def error(code):
    return {"ok": False, "error": code}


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

    @property
    def label(self):
        return self.label_text

    def response(self):
        return {"ok": True, "job": self.job, "state": self.state, "receipt": self.receipt}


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


class Spool:
    def __init__(self, initial, timeout, devices=None):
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
        self.jobs = {}
        self.active = 0
        # Physical sheets observed in the journals, keyed by job id.
        self.physical = {}
        self._single_queue = asyncio.Queue()
        self._shutdown = asyncio.Event()

    # ------------------------------------------------------------------ requests

    async def request(self, message):
        if not isinstance(message, dict):
            return error("bad_request")
        operation = message.get("op")
        if operation == "health" and set(message) == {"op"}:
            return {"ok": True, "active": self.active}
        if operation == "switch" and self.dual and set(message) == {"op", "printer"}:
            return await self.switch(message["printer"])
        if operation == "pickup" and self.dual and \
                set(message) == {"op", "job", "printer", "sheet", "collector"}:
            return self.pickup(message)
        job_id = message.get("job")
        if not identifier(job_id):
            return error("bad_request")
        job = self.jobs.get(job_id)
        if operation == "status" and set(message) == {"op", "job"}:
            return job.response() if job else error("unknown_job")
        text = message.get("label")
        if operation != "submit" or set(message) != {"op", "job", "label"} or not label(text):
            return error("bad_request")
        if job:
            return job.response() if job.label == text else error("job_conflict")
        if self.active >= MAX_ACTIVE or len(self.jobs) >= MAX_JOBS:
            return error("queue_full")
        job = Job(job_id, text, target=self.device)
        self.jobs[job_id] = job
        self.active += 1
        self._enqueue(job)
        return job.response()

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
        for job in list(self.jobs.values()):
            if job.state == "printed" or job.job in self.physical:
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
        return {"ok": True, "printer": printer}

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
        elif job.collector != collector:
            return error("picked_up")
        return {
            "ok": True,
            "job": job_id,
            "printer": printer,
            "sheet": sheet,
            "collector": job.collector,
        }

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
        try:
            reply = await asyncio.wait_for(
                exchange(device.socket, {"op": "cancel", "job": job.job}),
                self.timeout,
            )
        except (OSError, TimeoutError, ProtocolError):
            return False
        return isinstance(reply, dict) and reply.get("ok") is True

    async def _probe(self, device):
        try:
            reply = await asyncio.wait_for(exchange(device.socket, {"op": "health"}),
                                           self.timeout)
        except (OSError, TimeoutError, ProtocolError):
            return False
        return (
            isinstance(reply, dict) and reply.get("ok") is True
            and (not self.dual or reply.get("printer") == device.name)
        )

    def _mark_online(self, device):
        device.generation += 1
        device.online = True
        if not self.dual:
            return
        # A new process on the same socket and paper owns the journal again.
        # Every command the old process held is gone, so clear the in-flight
        # flag and reoffer the still-pending jobs assigned to it. Jobs whose
        # paper has already appeared are skipped by the worker.
        for job in self.jobs.values():
            if job.state == "printed" or job.job in self.physical:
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
        if not job.accounted:
            job.accounted = True
            self.active -= 1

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

    async def _device_worker(self, device):
        while not self._shutdown.is_set():
            job = await device.queue.get()
            device.offered.discard(job.job)
            if job.state == "printed" or job.job in self.physical:
                continue
            if job.target != device.name or not device.online:
                # Ownership moved, or the device went away before we could
                # print. Recovery or a later switch reoffers the job.
                continue
            job.attempts += 1
            token = f"a{job.attempts}"
            job.in_flight = True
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
                continue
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

    async def _supervise(self):
        while not self._shutdown.is_set():
            await asyncio.sleep(WATCH_INTERVAL)
            for device in self.devices.values():
                reachable = await self._probe(device)
                if reachable and not device.online:
                    self._mark_online(device)
                elif not reachable and device.online:
                    device.online = False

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
        self.physical[job_id] = {
            "printer": record["printer"],
            "sheet": record["sheet"],
            "label": label_text,
        }
        job = self.jobs.get(job_id)
        if job is not None and job.state != "printed":
            self._finalize(job, {"printer": record["printer"], "sheet": record["sheet"]})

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
                if (not isinstance(record, dict) or record.get("printer") != device.name
                        or record.get("sheet") != device.sheets):
                    raise RuntimeError(f"paper journal for {device.name} has a missing sheet")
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
    spool = Spool(args.device, args.ack_timeout, devices)
    await spool.run(args.socket)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", required=True)
    parser.add_argument("--device", required=True)
    parser.add_argument("--ack-timeout", type=float, default=2.0)
    parser.add_argument("--devices", default=None)
    args = parser.parse_args()
    if not math.isfinite(args.ack_timeout) or args.ack_timeout <= 0:
        parser.error("--ack-timeout must be finite and positive")
    if args.devices:
        try:
            args.devices = load_devices(args.devices, args.device)
        except argparse.ArgumentTypeError as exc:
            parser.error(str(exc))
    asyncio.run(main(args))
