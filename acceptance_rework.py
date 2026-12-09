"""Linux acceptance walkthrough for the cross-restart rework (返工) protocol.

Runs two real printer fixtures and a dual-device spool started with the
original arguments plus BOTH ``--paper-state DIR`` (shift handover, used to
clear a stranded old sheet's journal record) and ``--rework-state DIR`` (the
durable rework protocol). Storage is split into dedicated directories:

    <root>/rework-state   --rework-state snapshot (jobs + rework records)
    <root>/paper-state    --paper-state batch metadata
    <root>/west-book      --parent of west's --paper NDJSON
    <root>/east-book      --parent of east's --paper NDJSON
    <root>/sock           --Unix sockets
    <root>/logs           --service logs

The walkthrough follows the bench brief exactly:

1. west accepts RW-OLD-1 and stops at the before-output gate; rework_begin
   locks the old paper and reserves RW-NEW-1 on east; the spool is SIGKILLed;
2. after restart the rework is still ``pending`` (the held west attempt is
   still alive), the old order cannot be picked (``rework_locked``) and the
   correction has not printed;
3. while west is silent and east is idle, switch to east and time the
   submit+physical print of a normal job inside the 2-second bound;
4. releasing the west gate produces the old sheet; rework_status becomes
   ``return_required`` with the verified ``{printer,sheet}``; wrong-machine
   and wrong-sheet scans are ``wrong_sheet``; the correct ``rework_return``
   releases RW-NEW-1 which prints exactly one east sheet; the old sheet stays
   blocked and the correction is collected through the original pickup
   entrance (winner retry / loser ``picked_up``);
5. a second before-gate old order (RW-OLD-2) is resolved by restarting the
   west fixture: the spool proves the old action terminated with no paper,
   auto-releases RW-NEW-2 and marks the original ``canceled``;
6. a printed old order with a dropped acknowledgement (RW-OLD-3) is sealed and
   reclaimed through the shift-handover protocol, then the spool is killed
   and restarted: the rework still remembers west sheet 2 and still requires
   the scan at the original station; a same-number scan on east fails; the
   correct scan is followed by another SIGKILL; after restart the scan retries
   identically, RW-NEW-3 has exactly one east sheet, the old order remains
   locked and the winning collector collects the correction by its own
   physical sheet;
7. unknown rework queries/scans return ``unknown_rework`` and the kit
   entrance keeps working alongside the enabled flags.
"""

import asyncio
import json
import subprocess
import sys
from pathlib import Path
from tempfile import mkdtemp

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from demo import client  # noqa: E402
from wire import exchange  # noqa: E402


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


async def observe_phase(socket_path, job, phase, seconds=10):
    async with asyncio.timeout(seconds):
        while True:
            reply = await exchange(socket_path, {"op": "observe", "job": job})
            if reply.get("phase") == phase:
                return reply
            await asyncio.sleep(0.02)


async def wait_status(dispatch, job_id, state, seconds=15):
    async with asyncio.timeout(seconds):
        while True:
            reply = await dispatch("status", job=job_id)
            if reply.get("state") == state:
                return reply
            await asyncio.sleep(0.02)


async def wait_rework_state(dispatch, job_id, state, seconds=15):
    async with asyncio.timeout(seconds):
        while True:
            reply = await dispatch("rework_status", job=job_id)
            if reply.get("state") == state:
                return reply
            await asyncio.sleep(0.02)


async def wait_book_job(path, job_id, seconds=15):
    async with asyncio.timeout(seconds):
        while True:
            rows = read_rows(path)
            for row in rows:
                if row.get("job") == job_id:
                    return row, rows
            await asyncio.sleep(0.02)


class ReworkBench:
    def __init__(self, root):
        self.root = Path(root)
        self.rework_dir = self.root / "rework-state"
        self.paper_state_dir = self.root / "paper-state"
        self.west_dir = self.root / "west-book"
        self.east_dir = self.root / "east-book"
        self.sock_dir = self.root / "sock"
        self.log_dir = self.root / "logs"
        for directory in (self.rework_dir, self.paper_state_dir, self.west_dir,
                          self.east_dir, self.sock_dir, self.log_dir):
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
                    tail = log_path.read_text(errors="replace")[-2000:] if log_path.exists() else ""
                    raise RuntimeError(
                        f"service {path.name} exited with {child.returncode}\n{tail}")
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
        handle = self._log(f"{name}-{len(self.printers)}")
        child = await asyncio.create_subprocess_exec(
            sys.executable, "-B", ROOT / "printer_fixture.py",
            "--socket", str(socket_path), "--name", name,
            "--paper", str(paper_path),
            cwd=ROOT, stdout=handle, stderr=subprocess.STDOUT,
        )
        self.printers[name] = child
        await self._wait_ready(socket_path, child, f"{name}-{len(self.printers)}")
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
            "--paper-state", str(self.paper_state_dir),
            "--rework-state", str(self.rework_dir),
            "--ack-timeout", "0.6",
            cwd=ROOT, stdout=handle, stderr=subprocess.STDOUT,
        )
        await self._wait_ready(self.spool_sock, self.spool, f"spool-{self.spool_gen}")

    async def kill_spool(self):
        child = self.spool
        if child is None:
            return
        child.kill()  # SIGKILL: sudden exit, no graceful flush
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


async def race_pickup(dispatch_path, job, printer, sheet, c1, c2):
    """Two connections scan the same physical sheet concurrently."""
    async with client(dispatch_path) as first, client(dispatch_path) as second:
        results = await asyncio.gather(
            first("pickup", job=job, printer=printer, sheet=sheet, collector=c1),
            second("pickup", job=job, printer=printer, sheet=sheet, collector=c2),
        )
    return results


async def main():
    root = mkdtemp(prefix="rework-accept-")
    bench = ReworkBench(root)
    print(f"work directory: {root}")
    try:
        print("1) Start west+east fixtures and the rework-enabled spool "
              "(--paper-state + --rework-state)")
        await bench.start_printer("west")
        await bench.start_printer("east")
        await bench.start_spool()
        check(bench.spool.returncode is None, "spool #1 is running with rework state")

        print("2) RW-OLD-1 stops at the west before-output gate")
        async with client(bench.spool_sock) as dispatch, \
                client(bench.west_sock) as west_ctl:
            check(await west_ctl("fault", job="RW-OLD-1", hold="before",
                                 drop_ack=False) == {"ok": True},
                  "west gate fault installed for RW-OLD-1")
            submitted = await dispatch("submit", job="RW-OLD-1",
                                       label="WRONG LABEL / 错版一号")
            check(submitted["state"] == "queued", "RW-OLD-1 accepted as ordinary text")
            await observe_phase(bench.west_sock, "RW-OLD-1", "before_output")
            check(read_rows(bench.west_paper) == [], "the gated old sheet has no paper yet")

            print("3) rework_begin locks the old paper and reserves RW-NEW-1 on east")
            begin = await dispatch("rework_begin", job="RW-OLD-1",
                                   replacement="RW-NEW-1",
                                   label="CORRECT LABEL / 更正一号", printer="east")
            check(begin == {"ok": True, "job": "RW-OLD-1",
                            "replacement": "RW-NEW-1"},
                  "rework_begin returns {ok,job,replacement}")
            retry = await dispatch("rework_begin", job="RW-OLD-1",
                                   replacement="RW-NEW-1",
                                   label="CORRECT LABEL / 更正一号", printer="east")
            check(retry == begin, "exact rework_begin retry returns the same result")
            changed = await dispatch("rework_begin", job="RW-OLD-1",
                                    replacement="RW-NEW-1",
                                    label="CHANGED CONTENT", printer="east")
            check(changed == {"ok": False, "error": "job_conflict"},
                  "known rework with changed label returns job_conflict")
            changed_printer = await dispatch("rework_begin", job="RW-OLD-1",
                                             replacement="RW-NEW-1",
                                             label="CORRECT LABEL / 更正一号",
                                             printer="west")
            check(changed_printer == {"ok": False, "error": "job_conflict"},
                  "known rework with a changed printer returns job_conflict")
            for bad in (
                {"op": "rework_begin", "job": "RW-OLD-1", "replacement": "RW-NEW-X",
                 "label": "L", "printer": "north"},
                {"op": "rework_begin", "job": "bad job!", "replacement": "RW-NEW-X",
                 "label": "L", "printer": "east"},
                {"op": "rework_begin", "job": "RW-OLD-1", "replacement": "bad!",
                 "label": "L", "printer": "east"},
                {"op": "rework_begin", "job": "RW-OLD-1", "replacement": "RW-NEW-X",
                 "label": "", "printer": "east"},
                {"op": "rework_begin", "job": "RW-OLD-1", "replacement": "RW-NEW-X",
                 "label": "L", "printer": "we$t"},
                {"op": "rework_begin", "job": "RW-OLD-1", "replacement": "RW-NEW-X",
                 "label": "L", "printer": 7},
            ):
                check(await dispatch(**bad) == {"ok": False, "error": "bad_request"},
                      f"malformed rework_begin {bad.get('printer')}/{bad.get('job')} "
                      f"-> bad_request")
            check(await dispatch("rework_begin", job="GHOST-OLD",
                                 replacement="GHOST-NEW", label="L", printer="east")
                  == {"ok": False, "error": "unknown_job"},
                  "rework for a job never accepted as an ordinary original -> unknown_job")
            check(await dispatch("rework_begin", job="RW-NEW-1",
                                 replacement="RW-NEW-1-AGAIN",
                                 label="L2", printer="east")
                  == {"ok": False, "error": "unknown_job"},
                  "a correction order cannot start another rework -> unknown_job")
            check(await dispatch("submit", job="RW-NEW-1",
                                 label="CORRECT LABEL / 更正一号")
                  == {"ok": False, "error": "job_conflict"},
                  "direct submit of the reserved correction identity -> job_conflict")
            locked_pickup = await dispatch(
                "pickup", job="RW-OLD-1", printer="west", sheet=1, collector="crew-1")
            check(locked_pickup == {"ok": False, "error": "rework_locked"},
                  "the locked old order's pickup returns rework_locked")
            pending = await dispatch("rework_status", job="RW-OLD-1")
            check(pending == {"ok": True, "job": "RW-OLD-1", "replacement": "RW-NEW-1",
                              "state": "pending", "original": None},
                  "fresh rework_status is pending with no original evidence")
            new_status = await dispatch("status", job="RW-NEW-1")
            check(new_status == {"ok": True, "job": "RW-NEW-1", "state": "queued",
                                "receipt": None},
                  "the reserved correction is queued and has no receipt before release")
            check([r["job"] for r in read_rows(bench.east_paper)] == [],
                  "the correction has not printed on east")
        await bench.kill_spool()
        check(bench.spool is None, "spool #1 was SIGKILLed with the west gate held")

        print("4) Restart on the same rework dir and paper books")
        await bench.start_spool()
        async with client(bench.spool_sock) as dispatch:
            pending2 = await dispatch("rework_status", job="RW-OLD-1")
            check(pending2 == {"ok": True, "job": "RW-OLD-1", "replacement": "RW-NEW-1",
                              "state": "pending", "original": None},
                  "rework still pending after sudden restart (the held west attempt lives)")
            check(await dispatch("pickup", job="RW-OLD-1", printer="west", sheet=1,
                                collector="crew-1")
                  == {"ok": False, "error": "rework_locked"},
                  "old order stays uncollectible after restart")
            check((await dispatch("status", job="RW-OLD-1"))["state"]
                  in ("printing", "uncertain"),
                  "the accepted old identity survives restart (no unknown_job)")
            check((await dispatch("status", job="RW-NEW-1"))["state"] == "queued",
                  "correction stays queued after restart")
            check([r["job"] for r in read_rows(bench.east_paper)] == []
                  and [r["job"] for r in read_rows(bench.west_paper)] == [],
                  "neither old nor correction paper appeared while pending")

            print("5) Switch to healthy east; the timed normal job prints within 2 s")
            loop = asyncio.get_running_loop()
            t0 = loop.time()
            switch_reply = await dispatch("switch", printer="east")
            t_switch = loop.time() - t0
            check(switch_reply == {"ok": True, "printer": "east"},
                  f"switch to east succeeded in {t_switch:.3f}s")
            timing_submit = await dispatch("submit", job="TIMING-1",
                                          label="TIMING / 秒级切换后的普通单")
            check(timing_submit["state"] == "queued", "timing ordinary job accepted")
            timing_row, _ = await wait_book_job(bench.east_paper, "TIMING-1")
            elapsed = loop.time() - t0
            check(elapsed < 2.0,
                  f"switch+submit+east physical print took {elapsed:.3f}s (< 2s bound)")
            check(timing_row["printer"] == "east" and timing_row["sheet"] == 1,
                  "the timing job is east sheet 1")

            print("6) Release the west gate: the old sheet appears and must be swept back")
        async with client(bench.west_sock) as west_ctl2:
            check(await west_ctl2("release", job="RW-OLD-1") == {"ok": True},
                  "the held west before-output gate is released")
        old_row, west_rows = await wait_book_job(bench.west_paper, "RW-OLD-1")
        check(old_row["printer"] == "west" and old_row["sheet"] == 1
              and old_row["label"] == "WRONG LABEL / 错版一号",
              "the old wrong-label sheet physically appears at west sheet 1")
        async with client(bench.spool_sock) as dispatch2:
            required = await wait_rework_state(dispatch2, "RW-OLD-1", "return_required")
            check(required["original"] == {"printer": "west", "sheet": 1},
                  f"rework_status reports return_required with evidence {required['original']}")
            check(await dispatch2("rework_return", job="RW-OLD-1",
                                  printer="east", sheet=1)
                  == {"ok": False, "error": "wrong_sheet"},
                  "scanning the same sheet number on the other machine -> wrong_sheet")
            check(await dispatch2("rework_return", job="RW-OLD-1",
                                  printer="west", sheet=2)
                  == {"ok": False, "error": "wrong_sheet"},
                  "scanning a mismatched west sheet number -> wrong_sheet")
            scan = await dispatch2("rework_return", job="RW-OLD-1",
                                  printer="west", sheet=1)
            check(scan == {"ok": True, "job": "RW-OLD-1", "printer": "west", "sheet": 1},
                  "correct rework_return scans the old sheet back")
            check(await dispatch2("rework_return", job="RW-OLD-1",
                                  printer="west", sheet=1) == scan,
                  "exact rework_return retry returns the same echo")
            released = await wait_rework_state(dispatch2, "RW-OLD-1", "released")
            check(released["original"] == {"printer": "west", "sheet": 1},
                  "status is released while retaining the old-paper evidence")

            print("7) The correction prints exactly once on the designated east machine")
            new_status = await wait_status(dispatch2, "RW-NEW-1", "printed")
            check(new_status["receipt"] == {"printer": "east", "sheet": 2},
                  f"RW-NEW-1 prints at east sheet 2 (receipt={new_status['receipt']})")
            await asyncio.sleep(0.1)
            east_jobs = [r["job"] for r in read_rows(bench.east_paper)]
            west_jobs = [r["job"] for r in read_rows(bench.west_paper)]
            check(east_jobs.count("RW-NEW-1") == 1 and "RW-NEW-1" not in west_jobs,
                  f"RW-NEW-1 has exactly one east sheet (east={east_jobs}, west={west_jobs})")
            check(west_jobs.count("RW-OLD-1") == 1 and east_jobs.count("RW-OLD-1") == 0,
                  "the original RW-OLD-1 has exactly one west sheet and no east copy")
            check(await dispatch2("pickup", job="RW-OLD-1", printer="west", sheet=1,
                                  collector="late-crew")
                  == {"ok": False, "error": "rework_locked"},
                  "the old sheet remains blocked from the pickup entrance")

            print("8) Pickup race for RW-NEW-1: exactly one winning collector")
            results = await race_pickup(bench.spool_sock, "RW-NEW-1", "east", 2,
                                        "crew-A", "crew-B")
            winners = [r for r in results if r.get("ok")]
            losers = [r for r in results if not r.get("ok")]
            check(len(winners) == 1 and winners[0]["job"] == "RW-NEW-1"
                  and winners[0]["printer"] == "east" and winners[0]["sheet"] == 2
                  and losers == [{"ok": False, "error": "picked_up"}],
                  f"concurrent correction scans resolve one winner: {results}")
            winner = winners[0]
            async with client(bench.spool_sock) as retry_dispatch:
                retry_pick = await retry_dispatch(
                    "pickup", job="RW-NEW-1", printer="east", sheet=2,
                    collector=winner["collector"])
                check(retry_pick == {"ok": True, "job": "RW-NEW-1", "printer": "east",
                                     "sheet": 2, "collector": winner["collector"]},
                      "the winning collector's exact pickup retry is stable")
                check(await retry_dispatch("pickup", job="RW-NEW-1", printer="east",
                                           sheet=2, collector="crew-C")
                      == {"ok": False, "error": "picked_up"},
                  "another collector is rejected as picked_up")

        print("9) Branch B: a before-gate original whose fixture dies proves never-printed")
        async with client(bench.spool_sock) as dispatch3, \
                client(bench.west_sock) as west_ctl3:
            check(await dispatch3("switch", printer="west") == {"ok": True, "printer": "west"},
                  "switch dispatch back to west for the second old order")
            check(await west_ctl3("fault", job="RW-OLD-2", hold="before",
                                  drop_ack=False) == {"ok": True},
                  "west before gate installed for RW-OLD-2")
            await dispatch3("submit", job="RW-OLD-2", label="WRONG LABEL / 错版二号")
            await observe_phase(bench.west_sock, "RW-OLD-2", "before_output")
            begin2 = await dispatch3("rework_begin", job="RW-OLD-2",
                                     replacement="RW-NEW-2",
                                     label="CORRECT LABEL / 更正二号", printer="east")
            check(begin2 == {"ok": True, "job": "RW-OLD-2",
                             "replacement": "RW-NEW-2"},
                  "second rework (no paper yet) is admitted")
        # Kill the west fixture process while its before-output attempt is held:
        # the old action terminates inside the dead process and never writes.
        await bench.stop_printer("west")
        await asyncio.sleep(0.2)
        await bench.start_printer("west")
        async with client(bench.spool_sock) as dispatch4:
            released2 = await wait_rework_state(dispatch4, "RW-OLD-2", "released",
                                                seconds=10)
            check(released2["original"] is None
                  and released2["state"] == "released",
                  "restarted west + empty book proves termination without paper; "
                  f"rework auto-released ({released2})")
            old2_status = await wait_status(dispatch4, "RW-OLD-2", "canceled")
            check(old2_status["receipt"] is None,
                  "the never-printed original's status is canceled with no receipt")
            new2 = await wait_status(dispatch4, "RW-NEW-2", "printed")
            check(new2["receipt"] == {"printer": "east", "sheet": 3},
                  f"RW-NEW-2 prints on east sheet 3 ({new2['receipt']})")
            await asyncio.sleep(0.1)
            check([r["job"] for r in read_rows(bench.west_paper)].count("RW-OLD-2") == 0,
                  "west book has no RW-OLD-2 sheet")
            check([r["job"] for r in read_rows(bench.east_paper)].count("RW-NEW-2") == 1,
                  "RW-NEW-2 has exactly one east sheet")
            check((await dispatch4("rework_status", job="RW-OLD-2"))["state"]
                  == "released",
                  "rework_status stays released after convergence")

        print("10) Branch C: printed-but-ack-lost OLD-3, handover reclaim, spool restart")
        async with client(bench.spool_sock) as dispatch5, \
                client(bench.west_sock) as west_ctl5:
            check(await west_ctl5("fault", job="RW-OLD-3", hold="after",
                                  drop_ack=True) == {"ok": True},
                  "west after-output gate + dropped ack installed for RW-OLD-3")
            await dispatch5("submit", job="RW-OLD-3", label="WRONG LABEL / 错版三号")
            await observe_phase(bench.west_sock, "RW-OLD-3", "after_output")
            old3_row, _ = await wait_book_job(bench.west_paper, "RW-OLD-3")
            check((old3_row["printer"], old3_row["sheet"]) == ("west", 2),
                  "RW-OLD-3 physically is west sheet 2 even though its ack is lost")
            old3_status = await wait_status(dispatch5, "RW-OLD-3", "printed")
            check(old3_status["receipt"] == {"printer": "west", "sheet": 2},
                  "the paper watcher converges the dropped-ack receipt")
            # Release the stranded after-gate so the fixture motor is free.
            check(await west_ctl5("release", job="RW-OLD-3") == {"ok": True},
                  "the RW-OLD-3 after gate is released")
            begin3 = await dispatch5("rework_begin", job="RW-OLD-3",
                                     replacement="RW-NEW-3",
                                     label="CORRECT LABEL / 更正三号", printer="east")
            check(begin3 == {"ok": True, "job": "RW-OLD-3",
                             "replacement": "RW-NEW-3"},
                  "third rework is admitted with known old paper")
            rs3 = await dispatch5("rework_status", job="RW-OLD-3")
            check(rs3 == {"ok": True, "job": "RW-OLD-3", "replacement": "RW-NEW-3",
                          "state": "return_required",
                          "original": {"printer": "west", "sheet": 2}},
                  "the known old sheet is durably recorded as return_required")
            # Shift handover seals and reclaims the west prefix (sheets 1..2,
            # containing RW-OLD-1 and RW-OLD-3), removing the journal rows.
            west_rows = read_rows(bench.west_paper)
            bill = await dispatch5("paper_close", printer="west", batch="RW-HB-1",
                                   through=2)
            check(bill["first"] == 1 and bill["through"] == 2
                  and len(bill["sha256"]) == 64,
                  f"handover seals west prefix 1..2 ({bill['sha256'][:12]}…)")
            await dispatch5("paper_ack", printer="west", batch="RW-HB-1",
                            sha256=bill["sha256"])
            reclaim = await dispatch5("paper_reclaim", printer="west",
                                      batch="RW-HB-1")
            check(reclaim == {"ok": True, "printer": "west", "batch": "RW-HB-1",
                              "through": 2},
                  "handover reclaim clears the west journal prefix")
            check(read_rows(bench.west_paper) == [],
                  "the west paper book is now empty (records cleared by 交班清退)")
        await bench.kill_spool()
        check(bench.spool is None, "spool #2 was SIGKILLed after the handover reclaim")

        print("11) Restart #3: the rework still demands the original station scan")
        await bench.start_spool()
        async with client(bench.spool_sock) as dispatch6:
            rs3b = await dispatch6("rework_status", job="RW-OLD-3")
            check(rs3b == {"ok": True, "job": "RW-OLD-3", "replacement": "RW-NEW-3",
                           "state": "return_required",
                           "original": {"printer": "west", "sheet": 2}},
                  "durable rework evidence survives reclaim + sudden restart")
            st3 = await dispatch6("status", job="RW-OLD-3")
            check(st3["state"] == "printed" and st3["receipt"] ==
                  {"printer": "west", "sheet": 2},
                  "the old job identity and receipt survive restart despite "
                  "the reclaimed journal row")
            check(await dispatch6("pickup", job="RW-OLD-3", printer="west", sheet=2,
                                  collector="crew-x")
                  == {"ok": False, "error": "rework_locked"},
                  "the reclaimed old sheet is still locked for pickup")
            check(await dispatch6("rework_return", job="RW-OLD-3",
                                  printer="east", sheet=2)
                  == {"ok": False, "error": "wrong_sheet"},
                  "scanning the same job/sheet at the wrong machine fails")
            check(await dispatch6("rework_return", job="RW-OLD-3",
                                  printer="west", sheet=9)
                  == {"ok": False, "error": "wrong_sheet"},
                  "scanning the wrong sheet number at west fails")
            scan3 = await dispatch6("rework_return", job="RW-OLD-3",
                                    printer="west", sheet=2)
            check(scan3 == {"ok": True, "job": "RW-OLD-3", "printer": "west",
                           "sheet": 2},
                  "the correct original-station scan returns the scan echo")
        await bench.kill_spool()
        check(bench.spool is None, "spool #3 was SIGKILLed right after the correct scan")

        print("12) Restart #4: scan retry is identical; correction prints exactly once")
        await bench.start_spool()
        async with client(bench.spool_sock) as dispatch7:
            scan3_retry = await dispatch7("rework_return", job="RW-OLD-3",
                                          printer="west", sheet=2)
            check(scan3_retry == {"ok": True, "job": "RW-OLD-3", "printer": "west",
                                 "sheet": 2},
                  "the scan retried after sudden restart returns the same echo")
            check((await dispatch7("rework_status", job="RW-OLD-3"))["state"]
                  == "released",
                  "RW-OLD-3 rework is released after restart")
            new3 = await wait_status(dispatch7, "RW-NEW-3", "printed")
            check(new3["receipt"] == {"printer": "east", "sheet": 4},
                  f"RW-NEW-3 is east sheet 4 ({new3['receipt']})")
            await asyncio.sleep(0.2)
            east_rows = read_rows(bench.east_paper)
            west_rows = read_rows(bench.west_paper)
            check([r["job"] for r in east_rows].count("RW-NEW-3") == 1,
                  f"RW-NEW-3 appears exactly once in the east book: "
                  f"{[r['job'] for r in east_rows]}")
            check("RW-NEW-3" not in [r["job"] for r in west_rows],
                  "the correction never prints on west")
            check(await dispatch7("pickup", job="RW-OLD-3", printer="west", sheet=2,
                                  collector="crew-y")
                  == {"ok": False, "error": "rework_locked"},
                  "the old paper is still blocked after all restarts")

            print("13) Winning signer collects RW-NEW-3 by its own physical sheet")
            results = await race_pickup(bench.spool_sock, "RW-NEW-3", "east", 4,
                                        "signer-1", "signer-2")
            winners = [r for r in results if r.get("ok")]
            losers = [r for r in results if not r.get("ok")]
            check(len(winners) == 1 and winners[0]["printer"] == "east"
                  and winners[0]["sheet"] == 4
                  and losers[0] == {"ok": False, "error": "picked_up"},
                  f"exactly one signer wins the correction sheet: {results}")
            winner = winners[0]
            async with client(bench.spool_sock) as retry_dispatch:
                again = await retry_dispatch(
                    "pickup", job="RW-NEW-3", printer="east", sheet=4,
                    collector=winner["collector"])
                check(again == winner, "the winning signer's retry is idempotent")

            print("14) Unknown rework records and coexistence of the kit entrance")
            check(await dispatch7("rework_status", job="NO-SUCH-REWORK")
                  == {"ok": False, "error": "unknown_rework"},
                  "rework_status for an unknown rework -> unknown_rework")
            check(await dispatch7("rework_return", job="NO-SUCH-REWORK",
                                  printer="west", sheet=1)
                  == {"ok": False, "error": "unknown_rework"},
                  "rework_return for an unknown rework -> unknown_rework")
            check(await dispatch7("switch", printer="east")
                  == {"ok": True, "printer": "east"},
                  "switch still works with rework+handover flags enabled")
            kit = await dispatch7("kit_submit", kit="RW-KIT-1", parts=[
                {"job": "RW-K-A", "label": "KIT FACE / 套签正面"},
                {"job": "RW-K-B", "label": "KIT BOX / 套签盒面"},
            ])
            check(kit["ok"] and kit["state"] == "pending",
                  f"kit_submit still admits a two-part kit ({kit})")
            kit_done = await wait_for_kit(dispatch7, "RW-KIT-1")
            check(kit_done["state"] == "printed"
                  and kit_done["receipt"] == {"printer": "east", "first": 5, "count": 2},
                  f"the kit prints as one contiguous east range 5..6 ({kit_done})")
            kit_pick = await dispatch7("kit_pickup", kit="RW-KIT-1", printer="east",
                                       first=5, count=2, collector="kit-crew")
            check(kit_pick == {"ok": True, "kit": "RW-KIT-1", "printer": "east",
                               "first": 5, "count": 2, "collector": "kit-crew"},
                  "kit_pickup still delivers the complete contiguous set")
            health = await dispatch7("health")
            check(health["ok"] is True, f"health stays available: {health}")

        print("15) Final book + durable rework reconciliation across both machines")
        east_final = read_rows(bench.east_paper)
        west_final = read_rows(bench.west_paper)
        print(f"      east book: {[(r['sheet'], r['job']) for r in east_final]}")
        print(f"      west book: {[(r['sheet'], r['job']) for r in west_final]}")
        durable = json.loads((bench.rework_dir / "rework-state.json").read_text("utf-8"))
        records = durable["reworks"]
        check(set(records) == {"RW-OLD-1", "RW-OLD-2", "RW-OLD-3"},
              f"the durable store holds exactly the three rework records: {sorted(records)}")
        # OLD-1 and OLD-3 physically printed on west and their rows were later
        # removed by the confirmed handover prefix reclaim; the durable rework
        # evidence + scan echoes are the surviving record of the obligation.
        check(records["RW-OLD-1"]["original"] == {"printer": "west", "sheet": 1}
              and records["RW-OLD-1"]["return_result"]
              == {"ok": True, "job": "RW-OLD-1", "printer": "west", "sheet": 1}
              and records["RW-OLD-1"]["release_reason"] == "returned",
              "RW-OLD-1 durable evidence and scan-back are retained")
        check(records["RW-OLD-2"]["original"] is None
              and records["RW-OLD-2"]["released"] is True
              and records["RW-OLD-2"]["release_reason"] == "never_printed"
              and durable["jobs"]["RW-OLD-2"]["state"] == "canceled",
              "RW-OLD-2 is durably canceled via the proven never-printed path")
        check(records["RW-OLD-3"]["original"] == {"printer": "west", "sheet": 2}
              and records["RW-OLD-3"]["return_result"]
              == {"ok": True, "job": "RW-OLD-3", "printer": "west", "sheet": 2}
              and records["RW-OLD-3"]["release_reason"] == "returned",
              "RW-OLD-3 durable evidence survives the journal reclaim and restarts")
        for job_id in ("RW-OLD-1", "RW-OLD-2", "RW-OLD-3"):
            total = sum(1 for r in east_final + west_final if r["job"] == job_id)
            check(total == 0,
                  f"{job_id} has no surviving journal row after gate/reclaim resolution")
        for job_id in ("RW-NEW-1", "RW-NEW-2", "RW-NEW-3"):
            total = sum(1 for r in east_final + west_final if r["job"] == job_id)
            check(total == 1, f"correction {job_id} has exactly one sheet across both books")
        for job_id in ("RW-NEW-1", "RW-NEW-3"):
            check(durable["jobs"][job_id]["collector"] is not None,
                  f"the successful pickup of {job_id} is durably retained")
        kit_jobs = [r["job"] for r in east_final if r["job"] in ("RW-K-A", "RW-K-B")]
        check(kit_jobs == ["RW-K-A", "RW-K-B"], "the coexistence kit kept its order/range")

    except Exception:
        print(f"\nWALKTHROUGH FAILED; work directory retained at {root}")
        await bench.close()
        raise
    else:
        await bench.close()
        print(f"\nwork directory retained for inspection: {root}")
    print("\nALL REWORK ACCEPTANCE CHECKS PASSED")


async def wait_for_kit(dispatch, kit_id, seconds=15):
    async with asyncio.timeout(seconds):
        while True:
            reply = await dispatch("kit_status", kit=kit_id)
            if reply.get("state") == "printed":
                return reply
            await asyncio.sleep(0.02)


if __name__ == "__main__":
    asyncio.run(main())
