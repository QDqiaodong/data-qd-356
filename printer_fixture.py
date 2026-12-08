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
            for line in records:
                record = json.loads(line)
                self.sheet += 1
                if record["printer"] != name or record["sheet"] != self.sheet:
                    raise ValueError("paper journal belongs to a different printer or has a missing sheet")
        self.motor = asyncio.Lock()
        self.phases = {}
        self.faults = {}

    async def print_label(self, job, text):
        async with self.motor:
            self.phases[job] = "before_output"
            phase, gate, drop = self.faults.get(job, (None, None, False))
            if phase == "before":
                await gate.wait()
            self.sheet += 1
            record = {"printer": self.name, "sheet": self.sheet, "job": job, "label": text}
            with self.paper.open("ab") as output:
                output.write(encode(record))
                output.flush()
                os.fsync(output.fileno())
            self.phases[job] = "after_output"
            if phase == "after":
                await gate.wait()
            self.phases[job] = "ack_lost" if drop else "ack_ready"
            if drop:
                return None
            return {"ok": True, "job": job, "printer": self.name, "sheet": self.sheet}

    async def request(self, message):
        operation = message.get("op")
        job = message.get("job")
        if operation == "health" and set(message) == {"op"}:
            return {"ok": True, "printer": self.name}
        if identifier(job):
            if operation == "print" and set(message) == {"op", "job", "label"} and label(message["label"]):
                return await self.print_label(job, message["label"])
            if operation == "observe" and set(message) == {"op", "job"}:
                return {"ok": True, "phase": self.phases.get(job, "unseen")}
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
