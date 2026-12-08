"""Single-device label spool for a local dispatch bench."""

import argparse
import asyncio
import math
from dataclasses import dataclass

from wire import ProtocolError, exchange, identifier, label, serve


MAX_ACTIVE = 32
MAX_JOBS = 512


@dataclass
class Job:
    job: str
    label: str
    state: str = "queued"
    receipt: dict | None = None

    def response(self):
        return {"ok": True, "job": self.job, "state": self.state, "receipt": self.receipt}


def error(code):
    return {"ok": False, "error": code}


class Spool:
    def __init__(self, device, timeout):
        self.device = device
        self.timeout = timeout
        self.jobs = {}
        self.queue = asyncio.Queue()
        self.active = 0

    async def request(self, message):
        operation = message.get("op")
        if operation == "health" and set(message) == {"op"}:
            return {"ok": True, "active": self.active}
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
        job = self.jobs[job_id] = Job(job_id, text)
        self.active += 1
        self.queue.put_nowait(job)
        return job.response()

    async def print_jobs(self):
        while True:
            job = await self.queue.get()
            job.state = "printing"
            try:
                reply = await asyncio.wait_for(
                    exchange(self.device, {"op": "print", "job": job.job, "label": job.label}),
                    self.timeout,
                )
            except (OSError, TimeoutError, ProtocolError):
                reply = None
            if (
                reply and reply.get("ok") is True and reply.get("job") == job.job
                and identifier(reply.get("printer")) and type(reply.get("sheet")) is int
                and reply["sheet"] > 0
            ):
                job.state = "printed"
                job.receipt = {"printer": reply["printer"], "sheet": reply["sheet"]}
            else:
                job.state = "uncertain"
            self.active -= 1


async def main(args):
    spool = Spool(args.device, args.ack_timeout)
    worker = asyncio.create_task(spool.print_jobs())
    try:
        await serve(args.socket, spool.request)
    finally:
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", required=True)
    parser.add_argument("--device", required=True)
    parser.add_argument("--ack-timeout", type=float, default=2.0)
    args = parser.parse_args()
    if not math.isfinite(args.ack_timeout) or args.ack_timeout <= 0:
        parser.error("--ack-timeout must be finite and positive")
    asyncio.run(main(args))
