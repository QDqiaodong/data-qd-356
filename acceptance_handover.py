"""Linux acceptance walkthrough for the shift-handover (交班) protocol.

Runs two real printer fixtures and a dual-device spool started with the
original arguments plus ``--paper-state DIR``. The three local storage
places are independent dedicated directories:

    <root>/state       --paper-state handover metadata
    <root>/west-book   --parent of west's --paper NDJSON
    <root>/east-book   --parent of east's --paper NDJSON

The audit-side page archive is written to <root>/audit (a fourth location,
not counted by the 48 KiB local-size check).

The walkthrough follows the bench brief exactly:

* 256 real west sheets are filled through the spool and sealed as batch WB-1;
* one more west sheet (257) comes out, then the next sheet is held at the
  before-output gate; east numbers its own sheets from 1;
* paged rows are saved to the audit side and both books, fixed pages and the
  canonical digest are cross-checked independently;
* a wrong digest is rejected (wrong_digest) and reclaim without confirmation
  is rejected (ack_required);
* after the correct ack the spool is killed with SIGKILL and restarted;
* reclaim with hold_after clears the prefix and withholds the reply while
  other connections still query (retired_batch); the spool is killed again;
* the west gate is released (sheet 258 appears), the spool is restarted and
  the reclaim is retried idempotently; the west fixture is restarted on its
  suffix journal and the next batch WB-2 is verified contiguous (257..258);
* a normal west sheet with a dropped after-output acknowledgement is queried
  and collected through the original status/pickup entrance;
* east runs a full same-process close/ack/reclaim cycle and its reclaimed
  normal jobs are still queryable and collectible;
* the logical size of the three local places (including temp files and
  unlinked files still open by live processes) is asserted <= 48 KiB with at
  most 16 retained sheets per machine.
"""

import asyncio
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path
from tempfile import mkdtemp

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from demo import client  # noqa: E402
from wire import encode, exchange  # noqa: E402

PAGE = 4
SIZE_LIMIT = 48 * 1024


def check(cond, detail):
    if not cond:
        raise AssertionError(detail)
    print(f"  ok: {detail}")


def read_rows(path):
    path = Path(path)
    if not path.exists() or path.stat().st_size == 0:
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()
            if line.strip()]


def audit_digest(rows):
    """Independent re-implementation of the spec's canonical batch digest."""
    hasher = hashlib.sha256()
    for row in sorted(rows, key=lambda item: item["sheet"]):
        line = json.dumps(row, ensure_ascii=False, sort_keys=True,
                          separators=(",", ":")) + "\n"
        hasher.update(line.encode("utf-8"))
    return hasher.hexdigest()


async def observe(device_path, job, phase, seconds=15):
    async with asyncio.timeout(seconds):
        while True:
            reply = await exchange(device_path, {"op": "observe", "job": job})
            if reply.get("phase") == phase:
                return reply
            await asyncio.sleep(0.02)


async def wait_status(dispatch, job_id, state, seconds=20):
    async with asyncio.timeout(seconds):
        while True:
            reply = await dispatch("status", job=job_id)
            if reply.get("state") == state:
                return reply
            await asyncio.sleep(0.02)


async def wait_file_sheets(path, predicate, seconds=20, detail="paper state"):
    async with asyncio.timeout(seconds):
        while True:
            rows = read_rows(path)
            if predicate(rows):
                return rows
            await asyncio.sleep(0.03)
    raise AssertionError(f"timed out waiting for {detail}")


class HandoverBench:
    def __init__(self, root):
        self.root = Path(root)
        self.state_dir = self.root / "state"
        self.west_dir = self.root / "west-book"
        self.east_dir = self.root / "east-book"
        self.sock_dir = self.root / "sock"
        self.audit_dir = self.root / "audit"
        self.log_dir = self.root / "logs"
        for directory in (self.state_dir, self.west_dir, self.east_dir,
                          self.sock_dir, self.audit_dir, self.log_dir):
            directory.mkdir(parents=True, exist_ok=True)
        self.west_paper = self.west_dir / "paper.ndjson"
        self.east_paper = self.east_dir / "paper.ndjson"
        self.west_sock = self.sock_dir / "west.sock"
        self.east_sock = self.sock_dir / "east.sock"
        self.spool_sock = self.sock_dir / "spool.sock"
        self.devices_json = self.root / "devices.json"
        self.devices_json.write_text(json.dumps([
            {"printer": "west", "socket": str(self.west_sock),
             "paper": str(self.west_paper)},
            {"printer": "east", "socket": str(self.east_sock),
             "paper": str(self.east_paper)},
        ], indent=2), encoding="utf-8")
        self.printers = {}
        self.spool = None
        self.spool_gen = 0
        self.log_handles = []

    def _log(self, name):
        handle = open(self.log_dir / f"{name}.log", "wb")
        self.log_handles.append(handle)
        return handle

    async def _wait_ready(self, path, child, log_name, seconds=10):
        log_path = self.log_dir / f"{log_name}.log"
        async with asyncio.timeout(seconds):
            while True:
                if child.returncode is not None:
                    tail = ""
                    if log_path.exists():
                        tail = log_path.read_text(errors="replace")[-2000:]
                    raise RuntimeError(
                        f"service {path} exited with {child.returncode}\n{tail}")
                try:
                    reply = await exchange(path, {"op": "health"})
                except OSError:
                    await asyncio.sleep(0.02)
                    continue
                if isinstance(reply, dict) and reply.get("ok"):
                    return reply
                await asyncio.sleep(0.02)

    async def start_printer(self, name):
        socket_path = self.west_sock if name == "west" else self.east_sock
        paper_path = self.west_paper if name == "west" else self.east_paper
        handle = self._log(f"{name}")
        child = await asyncio.create_subprocess_exec(
            sys.executable, "-B", ROOT / "printer_fixture.py",
            "--socket", str(socket_path), "--name", name,
            "--paper", str(paper_path),
            cwd=ROOT, stdout=handle, stderr=subprocess.STDOUT,
        )
        self.printers[name] = child
        await self._wait_ready(socket_path, child, name)
        return child

    async def stop_printer(self, name):
        child = self.printers.pop(name, None)
        if child is None:
            return
        child.terminate()
        try:
            await asyncio.wait_for(child.wait(), 5)
        except TimeoutError:
            child.kill()
            await child.wait()

    async def start_spool(self):
        self.spool_gen += 1
        handle = self._log(f"spool-{self.spool_gen}")
        self.spool = await asyncio.create_subprocess_exec(
            sys.executable, "-B", ROOT / "spool.py",
            "--socket", str(self.spool_sock),
            "--device", str(self.west_sock),
            "--devices", str(self.devices_json),
            "--paper-state", str(self.state_dir),
            "--ack-timeout", "0.6",
            cwd=ROOT, stdout=handle, stderr=subprocess.STDOUT,
        )
        await self._wait_ready(self.spool_sock, self.spool, f"spool-{self.spool_gen}")

    async def kill_spool(self):
        child = self.spool
        if child is None:
            return
        child.kill()  # SIGKILL: sudden exit, no graceful state flush
        await child.wait()
        self.spool = None
        await asyncio.sleep(0.1)

    async def close(self):
        for name in list(self.printers):
            await self.stop_printer(name)
        if self.spool is not None and self.spool.returncode is None:
            self.spool.terminate()
            try:
                await asyncio.wait_for(self.spool.wait(), 5)
            except TimeoutError:
                self.spool.kill()
                await self.spool.wait()
        for handle in self.log_handles:
            try:
                handle.close()
            except OSError:
                pass

    def local_size(self):
        """Logical bytes of the three dedicated places plus deleted open fds."""
        total = 0
        details = []
        roots = [self.state_dir, self.west_dir, self.east_dir]
        for directory in roots:
            for current, _dirs, files in os.walk(directory):
                for name in files:
                    path = Path(current) / name
                    try:
                        size = path.stat().st_size
                    except FileNotFoundError:
                        continue
                    total += size
                    details.append((str(path.relative_to(self.root)), size))
        pids = []
        for child in list(self.printers.values()) + ([self.spool] if self.spool else []):
            if child is not None and child.pid is not None and child.returncode is None:
                pids.append(child.pid)
        for pid in pids:
            fd_dir = Path(f"/proc/{pid}/fd")
            if not fd_dir.is_dir():
                continue
            for fd in fd_dir.iterdir():
                try:
                    target = os.readlink(fd)
                except OSError:
                    continue
                if "(deleted)" not in target:
                    continue
                real = target.split(" (deleted)", 1)[0]
                if not any(str(directory) in real for directory in roots):
                    continue
                try:
                    size = os.fstat(fd.fileno()).st_size
                except OSError:
                    size = 0
                total += size
                details.append((f"deleted-fd pid={pid} {real}", size))
        return total, details


async def fill_west_256(dispatch):
    """Submit 256 real west jobs with a small in-flight window (active cap 32)."""
    total = 256
    window = 24
    outstanding = {}
    next_index = 1
    while next_index <= total or outstanding:
        while next_index <= total and len(outstanding) < window:
            job_id = f"wfill-{next_index:03d}"
            label = f"交接 W{next_index:03d} · 北"
            reply = await dispatch("submit", job=job_id, label=label)
            if reply.get("state") not in ("queued", "printing"):
                raise AssertionError(f"fill submit {job_id} rejected: {reply}")
            outstanding[job_id] = next_index
            next_index += 1
        await asyncio.sleep(0.03)
        for job_id in list(outstanding):
            status = await dispatch("status", job=job_id)
            if status.get("state") == "printed":
                outstanding.pop(job_id)


async def collect_pages(dispatch, printer, batch, first, audit_envelope_path,
                        audit_rows_path):
    """Page a batch with after=cursor, save envelopes/rows to the audit side."""
    all_rows = []
    after = first - 1
    with audit_envelope_path.open("w", encoding="utf-8") as envelopes, \
            audit_rows_path.open("w", encoding="utf-8") as rows_file:
        while True:
            reply = await dispatch("paper_page", printer=printer, batch=batch,
                                   after=after)
            if not reply.get("ok"):
                raise AssertionError(f"paper_page {printer}/{batch} after={after}: {reply}")
            envelopes.write(json.dumps(reply, ensure_ascii=False) + "\n")
            rows = reply["rows"]
            for row in rows:
                rows_file.write(json.dumps(row, ensure_ascii=False) + "\n")
            all_rows.extend(rows)
            if not rows:
                break
            after = rows[-1]["sheet"]
    return all_rows


def assert_rows_match_book(rows, book_path, lo, hi):
    book = {row["sheet"]: row for row in read_rows(book_path)}
    assert [row["sheet"] for row in rows] == list(range(lo, hi + 1)), \
        f"page rows are not contiguous {lo}..{hi}: {[r['sheet'] for r in rows]}"
    for row in rows:
        physical = book.get(row["sheet"])
        assert physical is not None, f"sheet {row['sheet']} missing from {book_path}"
        assert row == {key: physical[key] for key in ("printer", "sheet", "job", "label")}, \
            f"page row {row} != book record {physical}"
        assert set(row) == {"printer", "sheet", "job", "label"}


async def timed(op_call, limit=3.0):
    started = asyncio.get_running_loop().time()
    reply = await asyncio.wait_for(op_call(), timeout=limit)
    return reply, asyncio.get_running_loop().time() - started


async def main():
    root = mkdtemp(prefix="handover-accept-")
    bench = HandoverBench(root)
    print(f"work directory: {root}")
    try:
        print("1) Start both real fixtures (original args) and the handover spool")
        await bench.start_printer("west")
        await bench.start_printer("east")
        await bench.start_spool()
        check(bench.spool.returncode is None, "spool #1 is running with --paper-state")

        async with client(bench.spool_sock) as dispatch, \
                client(bench.west_sock) as west_ctl:
            print("2) Fill west with 256 real sheets through the spool")
            await fill_west_256(dispatch)
            west_rows = await wait_file_sheets(
                bench.west_paper, lambda rows: len(rows) >= 256,
                detail="west 256 sheets")
            check(len(west_rows) == 256 and [r["sheet"] for r in west_rows] == list(range(1, 257)),
                  "west journal holds exactly sheets 1..256 in order")
            check([r["job"] for r in west_rows[:3]] == ["wfill-001", "wfill-002", "wfill-003"],
                  "the 256 sheets carry their original job identities")

            print("3) Seal batch WB-1 [1..256]")
            bill1 = await dispatch("paper_close", printer="west", batch="WB-1", through=256)
            expected_digest_1 = audit_digest(west_rows)
            check(bill1 == {"ok": True, "printer": "west", "batch": "WB-1",
                            "first": 1, "through": 256, "sha256": expected_digest_1},
                  "paper_close WB-1 returns the bill with the independently computed digest")
            check(len(bill1["sha256"]) == 64 and bill1["sha256"] == bill1["sha256"].lower(),
                  "digest is lowercase SHA-256 hex")

            print("4) One extra west sheet (257), then hold the next sheet at the gate")
            extra = await dispatch("submit", job="w-extra", label="EXTRA 多出的一张 / 北")
            check(extra["state"] == "queued", "extra sheet job is accepted")
            extra_done = await wait_status(dispatch, "w-extra", "printed")
            check(extra_done["receipt"] == {"printer": "west", "sheet": 257},
                  "the extra sheet is west number 257")
            await west_ctl("fault", job="w-block", hold="before", drop_ack=False)
            await dispatch("submit", job="w-block", label="BLOCK 闸口前的第258张")
            await observe(bench.west_sock, "w-block", "before_output")
            west_now = read_rows(bench.west_paper)
            check([r["sheet"] for r in west_now] == list(range(1, 258)),
                  "the gated 258th sheet has not reached the journal yet")
            blocked_status = await wait_status(dispatch, "w-block", "uncertain")
            check(blocked_status["state"] == "uncertain",
                  "the spool deadline leaves the gated attempt uncertain without retrying it")

            print("5) East numbers its own sheets from 1 while west's gate is closed")
            for i in range(1, 5):
                reply = await exchange(bench.east_sock, {
                    "op": "print", "job": f"e-init-{i}",
                    "label": f"EAST-{i} 东机纸号", "token": f"a{i}"})
                check(reply.get("ok") and reply.get("sheet") == i,
                      f"east physical sheet {i} is produced by the real fixture")
            east_rows = read_rows(bench.east_paper)
            check([r["sheet"] for r in east_rows] == [1, 2, 3, 4]
                  and [r["printer"] for r in east_rows] == ["east"] * 4,
                  "east journal independently numbers sheets from 1")
            bill_e1 = await dispatch("paper_close", printer="east", batch="EB-1", through=4)
            check(bill_e1 == {"ok": True, "printer": "east", "batch": "EB-1",
                              "first": 1, "through": 4,
                              "sha256": audit_digest(east_rows)},
                  "east closes its own EB-1 batch with its own digest (batch ids are per machine)")

            print("6) Page both batches into the audit side and cross-check pages/books/digests")
            west_env = bench.audit_dir / "west-WB-1-pages.jsonl"
            west_rows_saved = bench.audit_dir / "west-WB-1-rows.jsonl"
            wb1_pages = await collect_pages(
                dispatch, "west", "WB-1", 1, west_env, west_rows_saved)
            check(len(wb1_pages) == 256 and [r["sheet"] for r in wb1_pages] == list(range(1, 257)),
                  "WB-1 pagination reconstructs all 256 fixed sheets")
            check([r["sheet"] for r in wb1_pages[:4]] == [1, 2, 3, 4]
                  and [r["job"] for r in wb1_pages[:4]] == [f"wfill-{i:03d}" for i in range(1, 5)],
                  "the first fixed page is exactly sheets 1..4 in order")
            check([r["sheet"] for r in wb1_pages[-4:]] == [253, 254, 255, 256],
                  "the last full page is sheets 253..256")
            assert_rows_match_book(wb1_pages, bench.west_paper, 1, 256)
            check(audit_digest(wb1_pages) == bill1["sha256"],
                  "digest recomputed from the audit-saved pages matches the sealed bill")
            tail = await dispatch("paper_page", printer="west", batch="WB-1", after=256)
            check(tail == {"ok": True, "rows": []},
                  "paging after the batch endpoint returns an empty page; sheet 257 stays out")

            east_env = bench.audit_dir / "east-EB-1-pages.jsonl"
            east_rows_saved = bench.audit_dir / "east-EB-1-rows.jsonl"
            eb1_pages = await collect_pages(
                dispatch, "east", "EB-1", 1, east_env, east_rows_saved)
            check([(r["sheet"], r["job"]) for r in eb1_pages]
                  == [(1, "e-init-1"), (2, "e-init-2"), (3, "e-init-3"), (4, "e-init-4")],
                  "east fixed pages carry the original jobs and labels")
            assert_rows_match_book(eb1_pages, bench.east_paper, 1, 4)
            check(audit_digest(eb1_pages) == bill_e1["sha256"],
                  "east audit pages reproduce the EB-1 digest")
            check((await dispatch("paper_page", printer="east", batch="WB-1", after=0))
                  == {"ok": False, "error": "unknown_batch"},
                  "a west batch id is unknown on east (machine-isolated batch space)")

            print("7) Wrong digest is refused; reclaim before confirmation is ack_required; "
                  "none of these waits on the closed gate")
            wrong, elapsed_wrong = await timed(lambda: dispatch(
                "paper_ack", printer="west", batch="WB-1", sha256="0" * 64))
            check(wrong == {"ok": False, "error": "wrong_digest"} and elapsed_wrong < 3,
                  f"a well-formed wrong digest returns wrong_digest immediately ({elapsed_wrong:.2f}s)")
            need_ack, elapsed_ack = await timed(lambda: dispatch(
                "paper_reclaim", printer="west", batch="WB-1"))
            check(need_ack == {"ok": False, "error": "ack_required"} and elapsed_ack < 3,
                  f"reclaim of an unconfirmed batch returns ack_required immediately ({elapsed_ack:.2f}s)")
            page_fast, elapsed_page = await timed(lambda: dispatch(
                "paper_page", printer="west", batch="WB-1", after=252))
            check(page_fast["ok"] and [r["sheet"] for r in page_fast["rows"]] == [253, 254, 255, 256]
                  and elapsed_page < 3,
                  f"paging stays fast while the west gate is closed ({elapsed_page:.2f}s)")

            print("8) Correct confirmation, then SIGKILL the spool")
            ack1 = await dispatch("paper_ack", printer="west", batch="WB-1",
                                  sha256=bill1["sha256"])
            check(ack1 == bill1, "the correct whole-batch digest confirms and returns the same bill")
            ack_e = await dispatch("paper_ack", printer="east", batch="EB-1",
                                   sha256=bill_e1["sha256"])
            check(ack_e == bill_e1, "east EB-1 is confirmed too (durable across the coming restart)")
        await bench.kill_spool()
        check(bench.spool is None, "spool #1 was killed with SIGKILL while the west gate stayed closed")

        print("9) Restart the spool on the same state and books; bills/pages survive sudden exit")
        await bench.start_spool()
        async with client(bench.spool_sock) as dispatch:
            ack_retry = await dispatch("paper_ack", printer="west", batch="WB-1",
                                       sha256=bill1["sha256"])
            check(ack_retry == bill1, "WB-1 ack retry after sudden restart returns the original bill")
            close_retry = await dispatch("paper_close", printer="west", batch="WB-1", through=256)
            check(close_retry == bill1, "WB-1 close retry after restart returns the original bill")
            mid_page = await dispatch("paper_page", printer="west", batch="WB-1", after=252)
            saved_last = [json.loads(line) for line in
                         (bench.audit_dir / "west-WB-1-pages.jsonl").read_text().splitlines()][-2]
            check(mid_page["rows"] == saved_last["rows"],
                  "the same fixed page is served after restart (disconnect/restart resume)")
            first_page = await dispatch("paper_page", printer="west", batch="WB-1", after=0)
            saved_first = [json.loads(line) for line in
                           (bench.audit_dir / "west-WB-1-pages.jsonl").read_text().splitlines()][0]
            check(first_page["rows"] == saved_first["rows"],
                  "the first fixed page is identical after restart")

            print("10) Reclaim WB-1 with hold_after while the gate is still closed; response is held")
            reader, writer = await asyncio.open_unix_connection(bench.spool_sock)
            try:
                writer.write(encode({"op": "paper_reclaim", "printer": "west",
                                     "batch": "WB-1", "hold_after": True}))
                await writer.drain()
                prefix_rows = await wait_file_sheets(
                    bench.west_paper,
                    lambda rows: len(rows) == 1 and rows[0]["sheet"] == 257,
                    detail="west prefix 1..256 removed")
                check(prefix_rows[0]["job"] == "w-extra",
                      "the local west prefix 1..256 is gone and sheet 257 remains in original NDJSON")
                state = json.loads((bench.state_dir / "handover-state.json").read_text("utf-8"))
                west_state = state["printers"]["west"]
                check(west_state["reclaimed_through"] == 256 and west_state["open"] is None
                      and west_state["last"]["batch"] == "WB-1",
                      "the durable state records WB-1 as the last reclaimed receipt")
                try:
                    held = await asyncio.wait_for(reader.readline(), timeout=1.2)
                    check(False, f"held reclaim response should not arrive, got {held!r}")
                except TimeoutError:
                    check(True, "the hold_after response is withheld on its connection")

                retired = await dispatch("paper_page", printer="west", batch="WB-1", after=0)
                check(retired == {"ok": False, "error": "retired_batch"},
                      "paging the reclaimed WB-1 returns retired_batch on another connection")
                east_still = await dispatch("paper_page", printer="east", batch="EB-1", after=0)
                check(east_still.get("ok") and [r["sheet"] for r in east_still["rows"]] == [1, 2, 3, 4],
                      "other machines and batches remain queryable while the response is held")
                health = await dispatch("health")
                check(health == {"ok": True, "active": 0},
                      "the spool keeps serving ordinary requests on other connections")
            finally:
                writer.close()
                try:
                    await writer.wait_closed()
                except (ConnectionError, BrokenPipeError):
                    pass

            print("11) Kill the holding spool again; release the west gate so sheet 258 prints")
            await bench.kill_spool()
        async with client(bench.west_sock) as west_ctl2:
            released = await west_ctl2("release", job="w-block")
            check(released == {"ok": True}, "the closed before-output gate is released")
        blocked_rows = await wait_file_sheets(
            bench.west_paper,
            lambda rows: any(r.get("job") == "w-block" and r.get("sheet") == 258 for r in rows),
            detail="west sheet 258 after gate release")
        check([r["sheet"] for r in blocked_rows] == [257, 258]
              and blocked_rows[-1]["job"] == "w-block",
              "releasing the gate lets the original fixture emit the next sheet with number 258")

        print("12) Restart spool #3 and retry the lost reclaim idempotently")
        await bench.start_spool()
        await asyncio.sleep(0.3)
        check(bench.spool.returncode is None, "spool #3 survives the suffix journal reconciliation")
        async with client(bench.spool_sock) as dispatch:
            retry_reclaim = await dispatch("paper_reclaim", printer="west", batch="WB-1")
            check(retry_reclaim == {"ok": True, "printer": "west", "batch": "WB-1", "through": 256},
                  "the retried reclaim returns the original echo after restart")
            retry_again = await dispatch("paper_reclaim", printer="west", batch="WB-1")
            check(retry_again == retry_reclaim, "a second reclaim retry is the same stable echo")
            check(await dispatch("paper_page", printer="west", batch="WB-1", after=0)
                  == {"ok": False, "error": "retired_batch"},
                  "WB-1 stays retired after the retry")

            print("13) Restart the west fixture on its suffix journal; it continues at sheet 259")
            await bench.stop_printer("west")
            await bench.start_printer("west")
            west_health = await exchange(bench.west_sock, {"op": "health"})
            check(west_health == {"ok": True, "printer": "west"},
                  "the west fixture restarts on the reclaimed suffix journal without a number reset")

            print("14) Seal the next west batch WB-2 over only the uncleared contiguous sheets")
            bill2 = await dispatch("paper_close", printer="west", batch="WB-2", through=258)
            west_book_now = read_rows(bench.west_paper)
            check(bill2 == {"ok": True, "printer": "west", "batch": "WB-2",
                            "first": 257, "through": 258,
                            "sha256": audit_digest(west_book_now)},
                  "WB-2 covers exactly the uncleared sheets 257..258 with continuous numbers")
            wb2_rows = await collect_pages(
                dispatch, "west", "WB-2", 257,
                bench.audit_dir / "west-WB-2-pages.jsonl",
                bench.audit_dir / "west-WB-2-rows.jsonl")
            check([(r["sheet"], r["job"]) for r in wb2_rows]
                  == [(257, "w-extra"), (258, "w-block")],
                  "WB-2 fixed pages are the two retained sheets in order")
            assert_rows_match_book(wb2_rows, bench.west_paper, 257, 258)

            print("15) Conflict, unknown-batch and boundary rules")
            check(await dispatch("paper_close", printer="west", batch="WB-2", through=258) == bill2,
                  "exact WB-2 close retry returns the same bill")
            check(await dispatch("paper_close", printer="west", batch="WB-2", through=257)
                  == {"ok": False, "error": "batch_conflict"},
                  "reusing a known batch id with a changed endpoint is batch_conflict")
            check(await dispatch("paper_close", printer="west", batch="WB-3", through=258)
                  == {"ok": False, "error": "batch_conflict"},
                  "opening a new batch while WB-2 is unreclaimed is batch_conflict")
            check(await dispatch("paper_close", printer="west", batch="WB-1", through=256) == bill1,
                  "the known reclaimed WB-1 endpoint retried exactly returns its original bill")
            check(await dispatch("paper_close", printer="west", batch="WB-1", through=257)
                  == {"ok": False, "error": "batch_conflict"},
                  "changing a known reclaimed batch endpoint is batch_conflict")
            check(await dispatch("paper_page", printer="west", batch="WB-2", after=255)
                  == {"ok": False, "error": "bad_request"},
                  "after below first-1 is bad_request")
            check(await dispatch("paper_page", printer="west", batch="WB-2", after=259)
                  == {"ok": False, "error": "bad_request"},
                  "after above through is bad_request")
            check(await dispatch("paper_page", printer="west", batch="WB-2", after="x")
                  == {"ok": False, "error": "bad_request"},
                  "non-integer after is bad_request")
            for op_kwargs in (
                    ("paper_page", {"printer": "west", "batch": "GHOST", "after": 0}),
                    ("paper_ack", {"printer": "west", "batch": "GHOST", "sha256": "a" * 64}),
                    ("paper_reclaim", {"printer": "west", "batch": "GHOST"})):
                op, fields = op_kwargs
                check(await dispatch(op, **fields) == {"ok": False, "error": "unknown_batch"},
                      f"{op} on an unknown batch returns unknown_batch")
            check(await dispatch("paper_close", printer="north", batch="B", through=1)
                  == {"ok": False, "error": "bad_request"},
                  "an unconfigured printer is bad_request")
            check(await dispatch("paper_close", printer="bad name!", batch="B", through=1)
                  == {"ok": False, "error": "bad_request"},
                  "a malformed printer identifier is bad_request")
            # While WB-2 is the one unreclaimed batch, a close naming a new
            # batch id is the 'open a new batch' conflict no matter the
            # endpoint; pure range validation is exercised after WB-2 clears.
            check(await dispatch("paper_close", printer="west", batch="WB-X", through=259)
                  == {"ok": False, "error": "batch_conflict"},
                  "a new batch id while WB-2 is unreclaimed is batch_conflict")
            check(await dispatch("paper_close", printer="west", batch="WB-X", through=256)
                  == {"ok": False, "error": "batch_conflict"},
                  "the open-batch conflict is reported for a new id regardless of endpoint")
            check(await dispatch("paper_ack", printer="west", batch="WB-2", sha256="0" * 64)
                  == {"ok": False, "error": "wrong_digest"},
                  "WB-2 wrong digest is wrong_digest")
            check(await dispatch("paper_ack", printer="west", batch="WB-2", sha256="nope")
                  == {"ok": False, "error": "bad_request"},
                  "a malformed digest field is bad_request")
            check(await dispatch("paper_reclaim", printer="west", batch="WB-2")
                  == {"ok": False, "error": "ack_required"},
                  "WB-2 stays reclaim-blocked until confirmed")

            print("16) Old entrance: query and collect a normal sheet whose device ack was dropped")
            async with client(bench.west_sock) as west_ctl3:
                await west_ctl3("fault", job="final-drop", hold="after", drop_ack=True)
                await dispatch("submit", job="final-drop", label="FINAL 丢掉设备回执的正常纸")
                await observe(bench.west_sock, "final-drop", "after_output")
                final_status = await wait_status(dispatch, "final-drop", "printed")
                check(final_status["receipt"] == {"printer": "west", "sheet": 259},
                      "the journal converges the dropped-ack sheet to west 259 via the old status")
                final_book = read_rows(bench.west_paper)
                check(final_book[-1] == {"printer": "west", "sheet": 259,
                                          "job": "final-drop",
                                          "label": "FINAL 丢掉设备回执的正常纸"},
                      "the original NDJSON record of the dropped-ack sheet is intact")
                await west_ctl3("release", job="final-drop")
            win = await dispatch("pickup", job="final-drop", printer="west", sheet=259,
                                 collector="audit-crew")
            check(win == {"ok": True, "job": "final-drop", "printer": "west",
                          "sheet": 259, "collector": "audit-crew"},
                  "the old pickup entrance hands out the dropped-ack physical sheet")
            check(await dispatch("pickup", job="final-drop", printer="west", sheet=259,
                                 collector="audit-crew") == win,
                  "the winning collector's pickup retry returns the same result")
            check(await dispatch("pickup", job="final-drop", printer="west", sheet=259,
                                 collector="other-crew")
                  == {"ok": False, "error": "picked_up"},
                  "another collector gets picked_up on the old entrance")
            check((await dispatch("paper_page", printer="west", batch="WB-2", after=258))
                  == {"ok": True, "rows": []},
                  "sheet 259 printed after WB-2 was sealed does not enter the batch")

            print("17) East same-process cycle: reclaimed normal jobs stay queryable/collectible")
            check(await dispatch("switch", printer="east") == {"ok": True, "printer": "east"},
                  "switch the live dispatch to east for the end-of-shift east cycle")
            for i, job_id in enumerate(("e2-a", "e2-b", "e2-c"), start=5):
                await dispatch("submit", job=job_id, label=f"E2-{i} 东班续纸")
                done = await wait_status(dispatch, job_id, "printed")
                check(done["receipt"] == {"printer": "east", "sheet": i},
                      f"east normal job {job_id} prints at continuing sheet {i}")
            check([r["sheet"] for r in read_rows(bench.east_paper)] == [1, 2, 3, 4, 5, 6, 7],
                  "east journal is still the continuous 1..7 before EB-1 reclaim")
            reclaim_e1 = await dispatch("paper_reclaim", printer="east", batch="EB-1")
            check(reclaim_e1 == {"ok": True, "printer": "east", "batch": "EB-1", "through": 4},
                  "the durable confirmed EB-1 prefix is reclaimed in spool #3")
            east_after = read_rows(bench.east_paper)
            check([(r["sheet"], r["job"]) for r in east_after]
                  == [(5, "e2-a"), (6, "e2-b"), (7, "e2-c")],
                  "east book keeps exactly the un-cleared suffix 5..7 in original NDJSON format")
            check(await dispatch("paper_reclaim", printer="east", batch="EB-1") == reclaim_e1,
                  "EB-1 reclaim retry is idempotent")
            check(await dispatch("paper_page", printer="east", batch="EB-1", after=0)
                  == {"ok": False, "error": "retired_batch"},
                  "EB-1 pages are retired after reclaim")
            bill_e2 = await dispatch("paper_close", printer="east", batch="EB-2", through=7)
            check(bill_e2 == {"ok": True, "printer": "east", "batch": "EB-2",
                              "first": 5, "through": 7,
                              "sha256": audit_digest(east_after)},
                  "EB-2 seals only the uncleared east suffix 5..7")
            eb2_rows = await collect_pages(
                dispatch, "east", "EB-2", 5,
                bench.audit_dir / "east-EB-2-pages.jsonl",
                bench.audit_dir / "east-EB-2-rows.jsonl")
            check([r["sheet"] for r in eb2_rows] == [5, 6, 7], "EB-2 pages are sheets 5..7")
            ack_e2 = await dispatch("paper_ack", printer="east", batch="EB-2",
                                    sha256=bill_e2["sha256"])
            check(ack_e2 == bill_e2, "EB-2 confirmation returns its bill")
            reclaim_e2 = await dispatch("paper_reclaim", printer="east", batch="EB-2")
            check(reclaim_e2 == {"ok": True, "printer": "east", "batch": "EB-2", "through": 7},
                  "EB-2 reclaim clears the east suffix")
            check(read_rows(bench.east_paper) == [], "the east paper path now reads empty NDJSON")
            for job_id, sheet, collector in (("e2-a", 5, "east-crew"),
                                             ("e2-b", 6, "east-crew"),
                                             ("e2-c", 7, "east-crew")):
                status = await dispatch("status", job=job_id)
                check(status["state"] == "printed" and status["receipt"]
                      == {"printer": "east", "sheet": sheet},
                      f"same-process job {job_id} is still queryable after its sheet was reclaimed")
                collected = await dispatch("pickup", job=job_id, printer="east", sheet=sheet,
                                           collector=collector)
                check(collected == {"ok": True, "job": job_id, "printer": "east",
                                    "sheet": sheet, "collector": collector},
                      f"the old pickup entrance still collects reclaimed sheet {sheet} of {job_id}")

            print("17b) Clear WB-2 and exercise pure range validation with no open west batch")
            check(await dispatch("paper_ack", printer="west", batch="WB-2",
                                  sha256=bill2["sha256"]) == bill2,
                  "WB-2 is confirmed before its reclaim")
            reclaim_wb2 = await dispatch("paper_reclaim", printer="west", batch="WB-2")
            check(reclaim_wb2 == {"ok": True, "printer": "west", "batch": "WB-2", "through": 258},
                  "WB-2 reclaim removes sheets 257..258, leaving only the later sheet 259")
            check([r["sheet"] for r in read_rows(bench.west_paper)] == [259],
                  "the west book keeps the un-batched sheet 259 in original NDJSON")
            check(await dispatch("paper_close", printer="west", batch="WB-R-LOW", through=258)
                  == {"ok": False, "error": "bad_request"},
                  "a through at the reclaimed boundary gives an empty range -> bad_request")
            check(await dispatch("paper_close", printer="west", batch="WB-R-HIGH", through=999)
                  == {"ok": False, "error": "bad_request"},
                  "a span over 256 sheets is bad_request")
            check(await dispatch("paper_close", printer="west", batch="WB-R-MISS", through=260)
                  == {"ok": False, "error": "bad_request"},
                  "a range naming a sheet that never physically printed is bad_request")
            bill_r = await dispatch("paper_close", printer="west", batch="WB-R-259", through=259)
            check(bill_r == {"ok": True, "printer": "west", "batch": "WB-R-259",
                             "first": 259, "through": 259,
                             "sha256": audit_digest(read_rows(bench.west_paper))},
                  "handover continues with a one-sheet batch over the remaining real sheet 259")
            r_page = await dispatch("paper_page", printer="west", batch="WB-R-259", after=258)
            check(r_page == {"ok": True, "rows": [
                {"printer": "west", "sheet": 259, "job": "final-drop",
                 "label": "FINAL 丢掉设备回执的正常纸"}]},
                  "the new single-sheet batch pages the dropped-ack job row correctly")

        print("18) Linux size accounting of the three dedicated local places (<= 48 KiB)")
        total, details = bench.local_size()
        for path, size in details:
            print(f"      {size:6d} B  {path}")
        leftover_temps = []
        for directory in (bench.state_dir, bench.west_dir, bench.east_dir):
            leftover_temps.extend(p for p in directory.rglob("*.tmp"))
        check(not leftover_temps, f"no leftover temp files: {leftover_temps}")
        west_kept = read_rows(bench.west_paper)
        east_kept = read_rows(bench.east_paper)
        check(len(west_kept) <= 16 and len(east_kept) <= 16,
              f"retained sheets per machine <= 16 (west={len(west_kept)}, east={len(east_kept)})")
        check(total <= SIZE_LIMIT,
              f"logical total of the three local places is {total} B <= 48 KiB ({SIZE_LIMIT} B)")
        du = await asyncio.create_subprocess_exec(
            "du", "-sb", "--apparent-size", str(bench.state_dir),
            str(bench.west_dir), str(bench.east_dir),
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        out, _ = await du.communicate()
        print("      du --apparent-size:\n" + "\n".join("        " + line for line in out.decode().splitlines()))

        print("19) Final audit-side reconciliation")
        audit_bills = {
            "WB-1": bill1, "EB-1": bill_e1, "WB-2": bill2, "EB-2": bill_e2}
        for batch, bill in audit_bills.items():
            rows_path = bench.audit_dir / f"{'west' if batch.startswith('W') else 'east'}-{batch}-rows.jsonl"
            saved = read_rows(rows_path)
            check(audit_digest(saved) == bill["sha256"],
                  f"audit archive {batch} ({len(saved)} rows) reproduces the sealed digest")
        audit_files = sorted(p.name for p in bench.audit_dir.glob("*.jsonl"))
        print(f"      audit files: {audit_files}")

    except Exception:
        print(f"\nWALKTHROUGH FAILED; work directory retained at {root}")
        await bench.close()
        raise
    else:
        await bench.close()
        print(f"\nwork directory retained for inspection: {root}")
    print("\nALL PAPER-HANDOVER ACCEPTANCE CHECKS PASSED")


if __name__ == "__main__":
    asyncio.run(main())
