"""Tests for the shift-handover (交班) paper-batch protocol.

Covers the canonical digest, durable state and prefix rewriting as pure unit
tests, plus real-process integration through the existing Unix socket:
batch lifecycle and idempotency, per-printer batch isolation, sudden spool
restart resume, gate independence for both before- and after-output gates,
an existing paper book enabled directly (a batch spanning pre-/post-enable
output), and the unchanged protocol when ``--paper-state`` is absent.
"""

import asyncio
import hashlib
import json
import shutil
import unittest
from pathlib import Path
from tempfile import mkdtemp

from demo import bench, client, dual_bench, read_paper, wait_for_request
from paper_handover import (
    PaperStateStore,
    batch_sha256,
    rewrite_journal_prefix_removed,
)
from spool import Spool
from wire import encode, exchange


def paper_rows(bench_like, name):
    path = bench_like.specs[name][1]
    return read_paper(path) if Path(path).exists() else []


async def observe_phase(socket_path, job, phase, seconds=10):
    await wait_for_request(
        lambda: exchange(socket_path, {"op": "observe", "job": job}),
        lambda reply: reply.get("phase") == phase,
        seconds=seconds,
    )


async def wait_job_printed(dispatch, job, seconds=15):
    async with asyncio.timeout(seconds):
        while True:
            reply = await dispatch("status", job=job)
            if reply.get("state") == "printed":
                return reply
            await asyncio.sleep(0.02)


def write_book(path, count, prefix="j", printer="west", label_fn=None):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for sheet in range(1, count + 1):
            record = {"printer": printer, "sheet": sheet,
                      "job": f"{prefix}-{sheet}",
                      "label": label_fn(sheet) if label_fn else f"LABEL {sheet}"}
            handle.write(json.dumps(record, ensure_ascii=False,
                                    separators=(",", ":")) + "\n")


class CanonicalDigestTest(unittest.TestCase):
    def test_digest_is_sorted_keys_compact_unicode_lf(self):
        rows = [
            {"printer": "west", "sheet": 2, "job": "j2", "label": "乙 · β"},
            {"printer": "west", "sheet": 1, "job": "j1", "label": "甲"},
        ]
        expected = hashlib.sha256()
        for row in sorted(rows, key=lambda r: r["sheet"]):
            expected.update(
                json.dumps(row, ensure_ascii=False, sort_keys=True,
                           separators=(",", ":")).encode("utf-8"))
            expected.update(b"\n")
        self.assertEqual(batch_sha256(rows), expected.hexdigest())
        # Key order inside each line is sorted (job,label,printer,sheet).
        line = json.dumps(rows[1], ensure_ascii=False, sort_keys=True,
                          separators=(",", ":"))
        self.assertEqual(list(json.loads(line).keys()),
                         ["job", "label", "printer", "sheet"])
        self.assertIn("甲", line)

    def test_rewrite_removes_prefix_keeps_raw_suffix(self):
        tmp = Path(mkdtemp(prefix="ho-rewrite-"))
        try:
            path = tmp / "paper.ndjson"
            raw_lines = [
                encode({"printer": "west", "sheet": 1, "job": "j1", "label": "L1"}),
                encode({"printer": "west", "sheet": 2, "job": "j2", "label": "L2"}),
                encode({"printer": "west", "sheet": 3, "job": "j3", "label": "L3"}),
            ]
            path.write_bytes(b"".join(raw_lines))
            kept = rewrite_journal_prefix_removed(path, 2)
            self.assertEqual(kept, 1)
            self.assertEqual(path.read_bytes(), raw_lines[2])
            self.assertEqual(list(tmp.glob("*.tmp")), [])
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_store_roundtrip_and_batch_lookup(self):
        tmp = Path(mkdtemp(prefix="ho-store-"))
        try:
            store = PaperStateStore(tmp)
            state = store.ensure_printer("west")
            batch = {"batch": "B1", "printer": "west", "first": 1, "through": 3,
                     "sha256": "a" * 64, "state": "frozen"}
            state["open"] = batch
            store.persist()
            reloaded = PaperStateStore(tmp)
            found = reloaded.find("west", "B1", reloaded.ensure_printer("west"))
            self.assertEqual(found[0], "open")
            self.assertEqual(found[1]["sha256"], "a" * 64)
            state2 = reloaded.ensure_printer("west")
            state2["open"] = None
            state2["last"] = batch
            state2["reclaimed_through"] = 3
            reloaded.persist()
            again = PaperStateStore(tmp)
            state3 = again.ensure_printer("west")
            self.assertEqual(again.find("west", "B1", state3)[0], "last")
            self.assertIsNone(again.find("west", "B2", state3))
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


class CloseLimitUnitTest(unittest.IsolatedAsyncioTestCase):
    async def test_256_sheet_boundary(self):
        tmp = Path(mkdtemp(prefix="ho-limit-"))
        try:
            paper = tmp / "book" / "paper.ndjson"
            write_book(paper, 257)
            devices = [{"printer": "west", "socket": str(tmp / "w.sock"),
                         "paper": str(paper)}]
            spool = Spool(str(tmp / "w.sock"), 1.0, devices,
                          paper_state=str(tmp / "state-ok"))
            ok = await spool.request(
                {"op": "paper_close", "printer": "west", "batch": "B256",
                 "through": 256})
            self.assertTrue(ok["ok"], ok)
            self.assertEqual((ok["first"], ok["through"]), (1, 256))
            spool2 = Spool(str(tmp / "w.sock"), 1.0, devices,
                            paper_state=str(tmp / "state-too-big"))
            too_big = await spool2.request(
                {"op": "paper_close", "printer": "west", "batch": "B257",
                 "through": 257})
            self.assertEqual(too_big, {"ok": False, "error": "bad_request"})
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


class HandoverCycleIntegrationTest(unittest.IsolatedAsyncioTestCase):
    async def test_close_page_wrong_digest_ack_reclaim_and_old_pickup(self):
        async with dual_bench(paper_state=True) as bench:
            west = bench.specs["west"][0]
            paper = bench.specs["west"][1]
            async with client(bench.spool_path) as dispatch:
                for i in range(1, 7):
                    accepted = await dispatch("submit", job=f"ho-j{i}",
                                              label=f"交接单 {i}")
                    self.assertEqual(accepted["state"], "queued")
                for i in range(1, 7):
                    done = await wait_job_printed(dispatch, f"ho-j{i}")
                    self.assertEqual(done["receipt"],
                                     {"printer": "west", "sheet": i})
                rows = paper_rows(bench, "west")
                digest = batch_sha256(rows)

                bill = await dispatch("paper_close", printer="west", batch="HB-1",
                                     through=6)
                self.assertEqual(bill, {"ok": True, "printer": "west",
                                         "batch": "HB-1", "first": 1, "through": 6,
                                         "sha256": digest})
                # Exact close retry is the same bill.
                self.assertEqual(
                    await dispatch("paper_close", printer="west", batch="HB-1", through=6),
                    bill)
                page1 = await dispatch("paper_page", printer="west", batch="HB-1", after=0)
                self.assertEqual([r["sheet"] for r in page1["rows"]], [1, 2, 3, 4])
                self.assertEqual(set(page1["rows"][0]),
                                 {"printer", "sheet", "job", "label"})
                page2 = await dispatch("paper_page", printer="west", batch="HB-1", after=4)
                self.assertEqual([r["sheet"] for r in page2["rows"]], [5, 6])
                self.assertEqual(
                    await dispatch("paper_page", printer="west", batch="HB-1", after=6),
                    {"ok": True, "rows": []})

                self.assertEqual(
                    await dispatch("paper_ack", printer="west", batch="HB-1",
                                   sha256="f" * 64),
                    {"ok": False, "error": "wrong_digest"})
                self.assertEqual(
                    await dispatch("paper_reclaim", printer="west", batch="HB-1"),
                    {"ok": False, "error": "ack_required"})
                self.assertEqual(
                    await dispatch("paper_ack", printer="west", batch="HB-1",
                                   sha256=digest), bill)
                echo = await dispatch("paper_reclaim", printer="west", batch="HB-1")
                self.assertEqual(echo, {"ok": True, "printer": "west",
                                         "batch": "HB-1", "through": 6})
                # The prefix is gone from the original path; the file is valid
                # original-format NDJSON (here empty).
                self.assertEqual(read_paper(paper), [])
                self.assertEqual(
                    await dispatch("paper_page", printer="west", batch="HB-1", after=0),
                    {"ok": False, "error": "retired_batch"})
                self.assertEqual(
                    await dispatch("paper_reclaim", printer="west", batch="HB-1"), echo)
                # Jobs accepted by this same spool process stay queryable and
                # collectible through the old entrance even though their sheet
                # numbers were reclaimed.
                status = await dispatch("status", job="ho-j1")
                self.assertEqual(status["state"], "printed")
                self.assertEqual(status["receipt"],
                                 {"printer": "west", "sheet": 1})
                collected = await dispatch("pickup", job="ho-j1", printer="west",
                                           sheet=1, collector="crew-ho")
                self.assertEqual(collected, {"ok": True, "job": "ho-j1",
                                             "printer": "west", "sheet": 1,
                                             "collector": "crew-ho"})
                self.assertEqual(
                    await dispatch("pickup", job="ho-j1", printer="west", sheet=1,
                                   collector="crew-ho"), collected)

    async def test_batch_ids_are_isolated_per_printer_and_survive_restart(self):
        async with dual_bench(start=("west", "east"), paper_state=True) as bench:
            west_sock, east_sock = bench.specs["west"][0], bench.specs["east"][0]
            for i in range(1, 4):
                reply = await exchange(west_sock, {"op": "print", "job": f"rw-{i}",
                                                    "label": f"W{i}", "token": f"a{i}"})
                self.assertTrue(reply["ok"])
            for i in range(1, 3):
                reply = await exchange(east_sock, {"op": "print", "job": f"re-{i}",
                                                    "label": f"E{i}", "token": f"a{i}"})
                self.assertTrue(reply["ok"])
            await wait_for_request(
                lambda: exchange(bench.spool_path, {"op": "health"}),
                lambda r: r and r.get("ok"))
            async with client(bench.spool_path) as dispatch:
                west_bill = await dispatch("paper_close", printer="west", batch="B1", through=3)
                east_bill = await dispatch("paper_close", printer="east", batch="B1", through=2)
                self.assertEqual(west_bill["printer"], "west")
                self.assertEqual(east_bill["printer"], "east")
                self.assertNotEqual(west_bill["sha256"], east_bill["sha256"])
                west_page_before = await dispatch("paper_page", printer="west",
                                                   batch="B1", after=0)
                self.assertEqual([r["job"] for r in west_page_before["rows"]],
                                 ["rw-1", "rw-2", "rw-3"])
                # The same batch id is unknown when addressed to the other
                # machine only if that machine never created it; here east's
                # B1 exists, so addressing east B1 returns east rows.
                east_page = await dispatch("paper_page", printer="east", batch="B1", after=0)
                self.assertEqual([r["job"] for r in east_page["rows"]], ["re-1", "re-2"])
                await dispatch("paper_ack", printer="west", batch="B1",
                               sha256=west_bill["sha256"])

            # Sudden SIGKILL of the spool, then a fresh process on the same
            # state directory and journals.
            bench.daemon.kill()
            await bench.daemon.wait()
            bench.daemon = None
            await bench.start_spool()
            async with client(bench.spool_path) as dispatch:
                self.assertEqual(
                    await dispatch("paper_close", printer="west", batch="B1", through=3),
                    west_bill)
                self.assertEqual(
                    await dispatch("paper_ack", printer="west", batch="B1",
                                   sha256=west_bill["sha256"]), west_bill)
                west_page_after = await dispatch("paper_page", printer="west",
                                                 batch="B1", after=0)
                self.assertEqual(west_page_after["rows"], west_page_before["rows"])
                echo = await dispatch("paper_reclaim", printer="west", batch="B1")
                self.assertEqual(echo, {"ok": True, "printer": "west",
                                         "batch": "B1", "through": 3})
                self.assertEqual(
                    await dispatch("paper_page", printer="west", batch="B1", after=0),
                    {"ok": False, "error": "retired_batch"})
                # East's independent B1 is still open and pageable.
                self.assertEqual(
                    (await dispatch("paper_page", printer="east", batch="B1", after=0))["rows"],
                    east_page["rows"])


class GateIndependenceTest(unittest.IsolatedAsyncioTestCase):
    async def test_before_output_gate_does_not_block_handover_and_numbering_continues(self):
        async with dual_bench(ack_timeout="0.5", paper_state=True) as bench:
            west_sock = bench.specs["west"][0]
            async with client(bench.spool_path) as dispatch, client(west_sock) as ctl:
                for job in ("g1", "g2"):
                    await dispatch("submit", job=job, label=f"GATE {job}")
                await wait_job_printed(dispatch, "g2")
                await ctl("fault", job="g3", hold="before", drop_ack=False)
                await dispatch("submit", job="g3", label="GATE g3")
                await observe_phase(west_sock, "g3", "before_output")

                bill = await dispatch("paper_close", printer="west", batch="GB", through=2)
                self.assertEqual((bill["first"], bill["through"]), (1, 2))
                self.assertEqual(
                    await dispatch("paper_ack", printer="west", batch="GB",
                                   sha256=bill["sha256"]), bill)
                loop = asyncio.get_running_loop()
                started = loop.time()
                echo = await dispatch("paper_reclaim", printer="west", batch="GB")
                self.assertLess(loop.time() - started, 3.0)
                self.assertEqual(echo["through"], 2)
                # The gate is still closed and the held attempt is untouched.
                phase = await exchange(west_sock, {"op": "observe", "job": "g3"})
                self.assertEqual(phase["phase"], "before_output")
                self.assertEqual(paper_rows(bench, "west"), [])

                await ctl("release", job="g3")
                await observe_phase(west_sock, "g3", "ack_ready", seconds=10)
                rows = await wait_for_request(
                    lambda: asyncio.to_thread(read_paper, bench.specs["west"][1]),
                    lambda rs: any(r["job"] == "g3" for r in rs), seconds=10)
                self.assertEqual([r["sheet"] for r in rows], [3])

            # Restart the fixture on the suffix-ish journal; the next print
            # must take sheet 4 rather than resetting to one.
            await bench.stop_printer("west")
            await bench.start_printer("west")
            reply = await exchange(west_sock, {"op": "print", "job": "g4",
                                                "label": "G4", "token": "a1"})
            self.assertTrue(reply["ok"], reply)
            self.assertEqual(reply["sheet"], 4, reply)

    async def test_after_output_ack_gate_allows_sealing_stranded_sheet(self):
        async with dual_bench(ack_timeout="0.5", paper_state=True) as bench:
            west_sock = bench.specs["west"][0]
            async with client(bench.spool_path) as dispatch, client(west_sock) as ctl:
                for job in ("a1", "a2"):
                    await dispatch("submit", job=job, label=f"AFTER {job}")
                await wait_job_printed(dispatch, "a2")
                await ctl("fault", job="a3", hold="after", drop_ack=False)
                await dispatch("submit", job="a3", label="AFTER a3")
                await observe_phase(west_sock, "a3", "after_output")
                await wait_job_printed(dispatch, "a3")
                rows = paper_rows(bench, "west")
                self.assertEqual([r["sheet"] for r in rows], [1, 2, 3])

                # The sheet whose acknowledgement is stranded behind the after
                # gate is still real paper and may be sealed into the batch.
                bill = await dispatch("paper_close", printer="west", batch="GA", through=3)
                self.assertEqual(bill["sha256"], batch_sha256(rows))
                page = await dispatch("paper_page", printer="west", batch="GA", after=0)
                self.assertEqual([r["job"] for r in page["rows"]], ["a1", "a2", "a3"])
                await dispatch("paper_ack", printer="west", batch="GA",
                               sha256=bill["sha256"])
                loop = asyncio.get_running_loop()
                started = loop.time()
                echo = await dispatch("paper_reclaim", printer="west", batch="GA")
                self.assertLess(loop.time() - started, 3.0)
                self.assertEqual(echo, {"ok": True, "printer": "west",
                                        "batch": "GA", "through": 3})
                phase = await exchange(west_sock, {"op": "observe", "job": "a3"})
                self.assertEqual(phase["phase"], "after_output")
                await ctl("release", job="a3")


class ExistingBookEnableTest(unittest.IsolatedAsyncioTestCase):
    async def test_existing_book_enabled_directly_batch_spans_output(self):
        from acceptance_handover import HandoverBench

        root = mkdtemp(prefix="ho-existing-")
        hb = HandoverBench(root)
        try:
            # Three physical records already exist in the dedicated paper dir
            # before the fixture or the handover-enabled spool is started.
            hb.west_paper.parent.mkdir(parents=True, exist_ok=True)
            with hb.west_paper.open("wb") as handle:
                for sheet in range(1, 4):
                    handle.write(encode({"printer": "west", "sheet": sheet,
                                         "job": f"old-{sheet}",
                                         "label": f"旧簿记录 {sheet}"}))
            await hb.start_printer("west")
            # The spool is not running yet, but the fixture still emits paper.
            early = await exchange(hb.west_sock, {"op": "print", "job": "pre-spool",
                                                  "label": "SPOOL DOWN", "token": "a1"})
            self.assertEqual(early["sheet"], 4, early)
            await hb.start_spool()
            async with client(hb.spool_sock) as dispatch:
                await dispatch("submit", job="new-1", label="启用后新单一")
                await dispatch("submit", job="new-2", label="启用后新单二")
                await wait_job_printed(dispatch, "new-2")
                rows = read_paper(hb.west_paper)
                self.assertEqual([r["sheet"] for r in rows], [1, 2, 3, 4, 5, 6])
                bill = await dispatch("paper_close", printer="west", batch="SPAN", through=6)
                self.assertEqual((bill["first"], bill["through"]), (1, 6))
                self.assertEqual(bill["sha256"], batch_sha256(rows))
                pages = []
                after = 0
                while True:
                    reply = await dispatch("paper_page", printer="west", batch="SPAN",
                                           after=after)
                    self.assertTrue(reply["ok"])
                    pages.extend(reply["rows"])
                    if not reply["rows"]:
                        break
                    after = reply["rows"][-1]["sheet"]
                self.assertEqual([r["job"] for r in pages],
                                 ["old-1", "old-2", "old-3", "pre-spool", "new-1", "new-2"])
        finally:
            await hb.close()
            shutil.rmtree(root, ignore_errors=True)


class HandoverDisabledTest(unittest.IsolatedAsyncioTestCase):
    async def test_dual_without_paper_state_keeps_original_protocol(self):
        async with dual_bench() as bench:
            async with client(bench.spool_path) as dispatch:
                for message in (
                        {"op": "paper_close", "printer": "west", "batch": "B", "through": 1},
                        {"op": "paper_page", "printer": "west", "batch": "B", "after": 0},
                        {"op": "paper_ack", "printer": "west", "batch": "B", "sha256": "a" * 64},
                        {"op": "paper_reclaim", "printer": "west", "batch": "B"}):
                    self.assertEqual(
                        await dispatch(**message),
                        {"ok": False, "error": "bad_request"}, message)
                # The ordinary dual protocol still works.
                reply = await dispatch("submit", job="plain-after", label="PLAIN")
                self.assertEqual(reply["state"], "queued")
                await wait_job_printed(dispatch, "plain-after")

    async def test_single_device_mode_does_not_expose_handover(self):
        async with bench() as (spool, _printer, _paper):
            async with client(spool) as dispatch:
                self.assertEqual(
                    await dispatch("paper_close", printer="west", batch="B", through=1),
                    {"ok": False, "error": "bad_request"})
                self.assertEqual(
                    await dispatch("health"), {"ok": True, "active": 0})


if __name__ == "__main__":
    unittest.main()
