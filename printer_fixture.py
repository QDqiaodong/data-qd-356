"""Local printer emulator. The paper journal represents physical output."""

import argparse
import asyncio
import json
import os
from pathlib import Path

from wire import encode, identifier, label, serve


class Printer:
    def __init__(self, name, paper):
        self.name = name
        self.paper = paper
        self.paper.touch(exist_ok=True)
        self.sheet = 0
        with self.paper.open(encoding="utf-8") as records:
            # The journal is normally a contiguous sequence starting at sheet
            # one. After a handover reclaim the prefix is removed and the
            # file is a contiguous suffix: anchor the per-printer counter at
            # its last sheet so the next output keeps the global numbering.
            expected = None
            last_sheet = 0
            for line in records:
                record = json.loads(line)
                sheet = record["sheet"]
                if record["printer"] != name or not isinstance(sheet, int) or sheet < 1:
                    raise ValueError("paper journal belongs to a different printer")
                if expected is None:
                    expected = sheet
                elif sheet != expected:
                    raise ValueError("paper journal has a missing or non-contiguous sheet")
                expected += 1
                last_sheet = sheet
            self.sheet = last_sheet
        self.motor = asyncio.Lock()
        self.phases = {}
        self.faults = {}
        # (job, token) pairs whose in-flight attempt was neutralized by a
        # cancel. A cancel voids one attempt of one job, not the job forever:
        # a later attempt carrying a new token may still print, while the
        # released old gate cannot replay its already-terminal token into a
        # second sheet. Tokens are scoped per job because every job numbers its
        # own attempts from one.
        self.cancels = set()
        # Most recent token seen for each job, so a job-only cancel can void
        # exactly the attempt currently held in the gate.
        self.latest_token = {}
        # Per-job token that already reached a terminal state (a physical
        # sheet or a cancellation). A replayed token never ejects again.
        self.terminal_tokens = {}

    async def print_label(self, job, text, token=None):
        async with self.motor:
            if token is not None:
                self.latest_token[job] = token
            if token is not None and self.terminal_tokens.get(job) == token:
                # The previous attempt already produced paper or was canceled.
                # Replaying the same token must never eject a second sheet.
                self.phases[job] = "duplicate"
                return {"ok": False, "error": "duplicate", "token": token}
            self.phases[job] = "before_output"
            phase, gate, drop = self.faults.get(job, (None, None, False))
            if phase == "before":
                await gate.wait()
            if (token is not None and (job, token) in self.cancels) or (
                    token is not None
                    and self.terminal_tokens.get(job) == token):
                if token is not None:
                    self.terminal_tokens[job] = token
                self.phases[job] = "canceled"
                return {"ok": False, "error": "canceled", "token": token}
            self.sheet += 1
            record = {"printer": self.name, "sheet": self.sheet, "job": job, "label": text}
            with self.paper.open("ab") as output:
                output.write(encode(record))
                output.flush()
                os.fsync(output.fileno())
            if token is not None:
                self.terminal_tokens[job] = token
            self.phases[job] = "after_output"
            if phase == "after":
                await gate.wait()
            self.phases[job] = "ack_lost" if drop else "ack_ready"
            if drop:
                return None
            return {"ok": True, "job": job, "printer": self.name,
                    "sheet": self.sheet, "token": token}

    async def request(self, message):
        operation = message.get("op")
        job = message.get("job")
        if operation == "health" and set(message) == {"op"}:
            return {"ok": True, "printer": self.name}
        if identifier(job):
            if (operation == "print"
                    and set(message) in ({"op", "job", "label"},
                                         {"op", "job", "label", "token"})
                    and label(message["label"])
                    and ("token" not in message or identifier(message["token"]))):
                return await self.print_label(job, message["label"],
                                              message.get("token"))
            if operation == "observe" and set(message) == {"op", "job"}:
                return {"ok": True, "phase": self.phases.get(job, "unseen")}
            if operation == "cancel" and (
                    set(message) == {"op", "job"}
                    or set(message) == {"op", "job", "token"}):
                token = message.get("token")
                if token is None:
                    # Job-only form: void the most recent attempt on this job.
                    token = self.latest_token.get(job)
                if token is not None:
                    # Void the specific attempt of this job, not other jobs that
                    # happen to reuse the same per-job token number.
                    self.cancels.add((job, token))
                if job in self.faults:
                    self.faults[job][1].set()
                return {"ok": True}
            if operation == "fault" and set(message) == {"op", "job", "hold", "drop_ack"}:
                hold, drop = message["hold"], message["drop_ack"]
                if (job not in self.phases and job not in self.faults
                        and hold in (None, "before", "after") and type(drop) is bool):
                    self.faults[job] = (hold, asyncio.Event(), drop)
                    return {"ok": True}
            if operation == "release" and set(message) == {"op", "job"} and job in self.faults:
                self.faults[job][1].set()
                return {"ok": True}
        return {"ok": False, "error": "bad_request"}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", required=True)
    parser.add_argument("--paper", required=True, type=Path)
    parser.add_argument("--name", required=True)
    args = parser.parse_args()
    if not identifier(args.name):
        parser.error("--name must be a valid identifier")
    printer = Printer(args.name, args.paper)
    asyncio.run(serve(args.socket, printer.request))
