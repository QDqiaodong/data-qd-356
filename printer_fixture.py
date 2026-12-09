"""Local printer emulator. The paper journal represents physical output."""

import argparse
import asyncio
import json
import os
from pathlib import Path

from raster import (
    RasterError,
    decode_chunk,
    oriented_matrix,
    parse_lr1,
    raster_label,
    row_black_counts,
)
from wire import ProtocolError, encode, exchange, identifier, label, serve


class Printer:
    def __init__(self, name, paper, raster_width=None, raster_black=None,
                 table_socket=None):
        self.name = name
        self.paper = paper
        # When a shared outfeed table is configured, shared jobs reach paper
        # only by being admitted to that table's single slot.
        self.table_socket = table_socket
        # Raster head limits. Both are None in the default text-only fixture;
        # when configured they arrive as a paired --raster-width/--raster-black.
        self.raster_width = raster_width
        self.raster_black = raster_black
        # Staged LR1 uploads keyed by the spool-generated session id. The
        # spool streams chunks while the station uploads so the bulk never
        # crosses the device socket inside the last-chunk-to-print window.
        self.raster_sessions = {}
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
        # Jobs designated as shared-table submissions. Their paper exists only
        # once the shared table admits the sheet into its single slot.
        self.shared = set()

    async def _place_on_table(self, job, text):
        """Wait until the shared table admits this sheet.

        Returns the table's item on admission, or None when the table is
        unreachable or refused/dropped the placement.
        """
        try:
            reply = await exchange(self.table_socket, {
                "op": "put", "job": job, "printer": self.name,
                "sheet": self.sheet + 1, "label": text,
            })
        except (OSError, TimeoutError, ProtocolError):
            return None
        if isinstance(reply, dict) and reply.get("ok") is True:
            return reply.get("item")
        return None

    async def _withdraw_from_table(self, job):
        if self.table_socket is None:
            return
        try:
            await exchange(self.table_socket, {"op": "withdraw", "job": job})
        except (OSError, TimeoutError, ProtocolError):
            pass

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
            if job in self.shared:
                # A shared sheet physically exists only after the single-slot
                # table admits it. The printer stops here (no paper yet); a
                # cancel while waiting withdraws the placement and frees the
                # slot for the other machine.
                if self.table_socket is None:
                    self.phases[job] = "table_unavailable"
                    return {"ok": False, "error": "table_unavailable"}
                self.phases[job] = "waiting_table"
                admitted = await self._place_on_table(job, text)
                if (token is not None and (job, token) in self.cancels) or (
                        token is not None
                        and self.terminal_tokens.get(job) == token):
                    await self._withdraw_from_table(job)
                    if token is not None:
                        self.terminal_tokens[job] = token
                    self.phases[job] = "canceled"
                    return {"ok": False, "error": "canceled", "token": token}
                if admitted is None:
                    self.phases[job] = "table_unavailable"
                    return {"ok": False, "error": "table_unavailable"}
                if not isinstance(admitted.get("sheet"), int):
                    self.phases[job] = "table_unavailable"
                    return {"ok": False, "error": "table_unavailable"}
                # The table's admission fixes this sheet's physical number.
                self.sheet = admitted["sheet"] - 1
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

    async def print_raster(self, job, token, sid, orientation):
        """Emit one staged LR1 raster sheet.

        The complete LR1 was streamed into ``raster_sessions[sid]`` during
        the upload. The fixture independently parses and validates it, applies
        the selected orientation, re-checks both head limits against the
        actual printed matrix (never cropping and never exceeding the single
        line black budget), computes the journal label digest over the
        oriented packed pixels and appends exactly one four-field record.
        Gate/cancel/token semantics mirror :meth:`print_label`.
        """
        async with self.motor:
            if token is not None:
                self.latest_token[job] = token
            if token is not None and self.terminal_tokens.get(job) == token:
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

            session = self.raster_sessions.get(sid)
            if session is None:
                # The staged stream is gone (typically a fixture restart);
                # the spool restreams and retries with the same attempt token.
                return {"ok": False, "error": "no_raster_session"}
            if self.raster_width is None or self.raster_black is None:
                return {"ok": False, "error": "raster_unsupported"}
            try:
                raster = parse_lr1(bytes(session))
                out_width, out_height, out_rows = oriented_matrix(
                    raster, orientation)
                black_per_line = row_black_counts(out_rows, out_width)
                if out_width > self.raster_width or \
                        max(black_per_line) > self.raster_black:
                    # Defense in depth: the spool already selected a fitting
                    # orientation. Refuse rather than crop or over-drive.
                    return {"ok": False, "error": "raster_limit_exceeded"}
                label = raster_label(out_width, out_height, out_rows)
            except RasterError:
                return {"ok": False, "error": "bad_raster"}

            self.sheet += 1
            record = {"printer": self.name, "sheet": self.sheet,
                      "job": job, "label": label}
            with self.paper.open("ab") as output:
                output.write(encode(record))
                output.flush()
                os.fsync(output.fileno())
            if token is not None:
                self.terminal_tokens[job] = token
            self.raster_sessions.pop(sid, None)
            self.phases[job] = "after_output"
            if phase == "after":
                await gate.wait()
            self.phases[job] = "ack_lost" if drop else "ack_ready"
            if drop:
                return None
            return {"ok": True, "job": job, "printer": self.name,
                    "sheet": self.sheet, "token": token, "label": label}

    async def raster_request(self, message, operation):
        if operation == "raster_open" and set(message) == {"op", "sid"}:
            sid = message["sid"]
            if not identifier(sid):
                return {"ok": False, "error": "bad_request"}
            # A new open replaces any stale staging buffer for this id.
            self.raster_sessions[sid] = bytearray()
            return {"ok": True}
        if operation == "raster_abort" and set(message) == {"op", "sid"}:
            sid = message["sid"]
            if not identifier(sid):
                return {"ok": False, "error": "bad_request"}
            self.raster_sessions.pop(sid, None)
            return {"ok": True}
        if operation == "raster_data" and \
                set(message) == {"op", "sid", "seq", "data"}:
            sid, seq, data = message["sid"], message["seq"], message["data"]
            if not identifier(sid) or type(seq) is not int or seq < 1 \
                    or not isinstance(data, str):
                return {"ok": False, "error": "bad_request"}
            try:
                chunk = decode_chunk(data)
            except RasterError:
                return {"ok": False, "error": "bad_raster"}
            session = self.raster_sessions.get(sid)
            if session is None:
                return {"ok": False, "error": "no_raster_session"}
            session.extend(chunk)
            return {"ok": True}
        if operation == "raster_print" and \
                set(message) == {"op", "job", "token", "sid", "orientation"}:
            job, token, sid, orientation = (
                message["job"], message["token"], message["sid"],
                message["orientation"])
            if not (identifier(job) and identifier(token) and identifier(sid)
                    and orientation in ("none", "cw")):
                return {"ok": False, "error": "bad_request"}
            return await self.print_raster(job, token, sid, orientation)
        return {"ok": False, "error": "bad_request"}

    async def request(self, message, session=None):
        operation = message.get("op")
        job = message.get("job")
        if operation == "health" and set(message) == {"op"}:
            reply = {"ok": True, "printer": self.name}
            if self.raster_width is not None and self.raster_black is not None:
                reply["raster_width"] = self.raster_width
                reply["raster_black"] = self.raster_black
            return reply
        if self.raster_width is not None and operation in (
                "raster_open", "raster_data", "raster_abort", "raster_print"):
            return await self.raster_request(message, operation)
        if identifier(job):
            if (operation == "print"
                    and set(message) in ({"op", "job", "label"},
                                         {"op", "job", "label", "token"},
                                         {"op", "job", "label", "token", "shared"},
                                         {"op", "job", "label", "shared"})
                    and label(message["label"])
                    and ("token" not in message or identifier(message["token"]))
                    and ("shared" not in message or type(message["shared"]) is bool)):
                if message.get("shared") is True:
                    self.shared.add(job)
                return await self.print_label(job, message["label"],
                                              message.get("token"))
            if operation == "shared" and set(message) == {"op", "job"}:
                # Idempotently designate (or predict) a shared-table job; used
                # to replay a pending shared placement after a fixture restart.
                self.shared.add(job)
                return {"ok": True}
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
    parser.add_argument("--raster-width", type=int, default=None,
                        help="maximum printable paper width in dots (1..4096)")
    parser.add_argument("--raster-black", type=int, default=None,
                        help="maximum black dots on one print line (0..width)")
    parser.add_argument("--table-socket", default=None,
                        help="shared outfeed table control socket for table_submit jobs")
    args = parser.parse_args()
    if not identifier(args.name):
        parser.error("--name must be a valid identifier")
    if (args.raster_width is None) != (args.raster_black is None):
        parser.error("--raster-width and --raster-black must be configured "
                     "together (or both omitted for text-only mode)")
    if args.raster_width is not None:
        if not 1 <= args.raster_width <= 4096:
            parser.error("--raster-width must be within 1..4096")
        if not 0 <= args.raster_black <= args.raster_width:
            parser.error("--raster-black must be within 0..--raster-width")
    printer = Printer(args.name, args.paper,
                      args.raster_width, args.raster_black,
                      args.table_socket)
    asyncio.run(serve(args.socket, printer.request))
