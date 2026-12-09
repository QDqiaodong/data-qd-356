"""Single-slot shared outfeed table fed by two printers.

The table holds at most one physical sheet. A printer asks the table to
accept a sheet (``put``); when the slot is occupied the printer waits, and
only the printer whose ``put`` is admitted writes its paper-journal record.
The scanner removes the sheet with ``take``; the removal itself is the
success, so a lost or held reply never undoes it and the freed slot is
handed to the oldest waiting printer immediately.
"""

import argparse
import asyncio
from collections import deque

from wire import ProtocolError, identifier, label, serve


class Table:
    def __init__(self, name="table"):
        self.name = name
        # The one physical sheet on the table: {printer,sheet,job,label}.
        self.item = None
        # Actual number of sheets physically taken off the table.
        self.taken = 0
        # Durable-in-process take ledger keyed by job. It is the authority
        # for a winning scanner's retry, even after the table moved on.
        self.ledger = {}
        # FIFO of put requests waiting for the slot.
        self.waiters = deque()
        self.waiting = {}
        self.faults = {}
        self.phases = {}
        self.take_lock = asyncio.Lock()

    # ------------------------------------------------------------------ state

    @staticmethod
    def _copy(item):
        return dict(item) if item is not None else None

    def _state(self):
        return {
            "ok": True,
            "item": self._copy(self.item),
            "taken": self.taken,
            "ledger": {job: dict(entry) for job, entry in self.ledger.items()},
            "phases": dict(self.phases),
        }

    # ------------------------------------------------------------------ put

    @staticmethod
    def _same(a, b):
        return a["printer"] == b["printer"] and a["sheet"] == b["sheet"] \
            and a["job"] == b["job"]

    async def put(self, entry):
        if self.item is not None and self._same(self.item, entry):
            # A retried placement of the sheet already on the table.
            return {"ok": True, "item": self._copy(self.item)}
        if entry["job"] in self.ledger:
            # This job's sheet was already placed and taken once. A replay
            # must never produce a second physical sheet.
            return {"ok": False, "error": "duplicate"}
        if entry["job"] in self.waiting:
            future, _ = self.waiting[entry["job"]]
            if not await asyncio.shield(future):
                return {"ok": False, "error": "table_unavailable"}
            return {"ok": True, "item": dict(entry)}
        if self.item is None:
            self.item = dict(entry)
            return {"ok": True, "item": self._copy(self.item)}
        future = asyncio.get_running_loop().create_future()
        self.waiting[entry["job"]] = (future, dict(entry))
        self.waiters.append(entry["job"])
        if not await asyncio.shield(future):
            return {"ok": False, "error": "table_unavailable"}
        return {"ok": True, "item": dict(entry)}

    def _promote(self):
        # The oldest waiting put receives the freed slot immediately.
        while self.waiters:
            job = self.waiters.popleft()
            pending = self.waiting.pop(job, None)
            if pending is None:
                continue
            future, entry = pending
            if not future.done():
                self.item = dict(entry)
                future.set_result(True)
                return

    def withdraw(self, job):
        # A printer that was admitted but then abandoned the sheet (its attempt
        # was canceled) clears the slot so the other machine can use it.
        if self.item is not None and self.item["job"] == job:
            self.item = None
            self._promote()
            return {"ok": True}
        pending = self.waiting.pop(job, None)
        if pending is not None:
            future, _entry = pending
            if not future.done():
                future.set_result(False)
            return {"ok": True}
        return {"ok": True}

    # ------------------------------------------------------------------ take

    async def take(self, job, printer, sheet, collector, token):
        known = self.ledger.get(job)
        if known is not None:
            if known["printer"] != printer or known["sheet"] != sheet:
                return {"ok": False, "error": "wrong_sheet"}
            if known["collector"] != collector:
                return {"ok": False, "error": "picked_up"}
            # An exact retry with the same token replays the ledger result
            # without touching the slot. This is the safe path for a spool
            # recovering a lost take reply.
            if token is not None and known.get("token") == token:
                known["results"] = known.get("results", 0) + 1
            return {"ok": True, "job": job, "printer": printer,
                    "sheet": sheet, "collector": known["collector"]}
        async with self.take_lock:
            item = self.item
            if item is None or item["printer"] != printer \
                    or item["sheet"] != sheet or item["job"] != job:
                return {"ok": False, "error": "wrong_sheet"}
            fault = self.faults.get(job)
            self.phases[job] = "before_removal"
            if fault is not None and fault["hold"] in ("before", "both"):
                await fault["before"].wait()
            if self.item is not item:
                # A previously admitted take won the physical sheet.
                return {"ok": False, "error": "wrong_sheet"}
            self.item = None
            self.taken += 1
            self.ledger[job] = {
                "job": job, "printer": printer, "sheet": sheet,
                "collector": collector, "token": token,
                "results": 0,
            }
            self.phases[job] = "after_removal"
            self._promote()
        if fault is not None and fault["hold"] in ("after", "both"):
            await fault["after"].wait()
        self.phases[job] = "taken"
        if fault is not None and fault["drop"]:
            # The removal is committed but this reply is withheld.
            self.ledger[job]["results"] = 1
            return None
        return {"ok": True, "job": job, "printer": printer,
                "sheet": sheet, "collector": collector}

    # ------------------------------------------------------------------ faults

    def fault(self, message):
        if set(message) != {"op", "job", "hold", "drop_ack"}:
            return {"ok": False, "error": "bad_request"}
        job, hold, drop = message["job"], message["hold"], message["drop_ack"]
        if not identifier(job) or hold not in (None, "before", "after", "both") \
                or type(drop) is not bool:
            return {"ok": False, "error": "bad_request"}
        if job in self.faults:
            # Re-arming an unused stop is allowed (a take may have been held
            # and released without removing); once taken it is final.
            if job in self.ledger:
                return {"ok": False, "error": "bad_request"}
        elif job in self.phases:
            return {"ok": False, "error": "bad_request"}
        self.faults[job] = {
            "hold": hold,
            "drop": drop,
            "before": asyncio.Event(),
            "after": asyncio.Event(),
        }
        return {"ok": True}

    def release(self, message):
        keys = set(message)
        if keys not in ({"op", "job"}, {"op", "job", "stage"}):
            return {"ok": False, "error": "bad_request"}
        job = message["job"]
        stage = message.get("stage")
        if not identifier(job) or stage not in (None, "before", "after"):
            return {"ok": False, "error": "bad_request"}
        fault = self.faults.get(job)
        if fault is None:
            return {"ok": False, "error": "bad_request"}
        if stage == "before":
            fault["before"].set()
        elif stage == "after":
            fault["after"].set()
        elif not fault["before"].is_set() and fault["hold"] in ("before", "both"):
            # A single release frees the stop that is currently holding:
            # first the pre-removal one, then the post-removal one.
            fault["before"].set()
        elif not fault["after"].is_set() and fault["hold"] in ("after", "both"):
            fault["after"].set()
        else:
            fault["before"].set()
            fault["after"].set()
        return {"ok": True}

    # ------------------------------------------------------------------ requests

    async def request(self, message, session=None):
        if not isinstance(message, dict):
            return {"ok": False, "error": "bad_request"}
        operation = message.get("op")
        if operation in ("health", "state") and set(message) == {"op"}:
            return {**self._state(), "printer": "table"}
        if operation == "observe" and set(message) in ({"op"}, {"op", "job"}):
            job = message.get("job")
            if job is not None and not identifier(job):
                return {"ok": False, "error": "bad_request"}
            reply = self._state()
            reply["job"] = job
            reply["phase"] = self.phases.get(job, "unseen") if job else None
            return reply
        if operation == "put" and set(message) == {
                "op", "job", "printer", "sheet", "label"}:
            job, printer = message["job"], message["printer"]
            sheet, text = message["sheet"], message["label"]
            if not (identifier(job) and identifier(printer)
                    and type(sheet) is int and sheet > 0 and label(text)):
                return {"ok": False, "error": "bad_request"}
            return await self.put(
                {"job": job, "printer": printer, "sheet": sheet, "label": text})
        if operation == "take" and set(message) in (
                {"op", "job", "printer", "sheet", "collector"},
                {"op", "job", "printer", "sheet", "collector", "token"}):
            job, printer = message["job"], message["printer"]
            sheet, collector = message["sheet"], message["collector"]
            token = message.get("token")
            if not (identifier(job) and identifier(printer)
                    and identifier(collector)
                    and type(sheet) is int and sheet > 0
                    and (token is None or identifier(token))):
                return {"ok": False, "error": "bad_request"}
            return await self.take(job, printer, sheet, collector, token)
        if operation == "withdraw" and set(message) == {"op", "job"}:
            job = message["job"]
            if not identifier(job):
                return {"ok": False, "error": "bad_request"}
            return self.withdraw(job)
        if operation == "fault":
            return self.fault(message)
        if operation == "release":
            return self.release(message)
        return {"ok": False, "error": "bad_request"}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", required=True)
    parser.add_argument("--name", default="table")
    args = parser.parse_args()
    if not identifier(args.name):
        parser.error("--name must be a valid identifier")
    asyncio.run(serve(args.socket, Table(args.name).request))
