"""Tests for the cross-restart rework (返工) protocol.

Pure in-process Spool tests pin the exact wire codes, check ordering
(picked_up -> job_conflict -> queue_full), identity/capacity accounting and
durable snapshot restore. Real-process integration tests cover the headline
sudden-restart flow: a before-output old order locked across a SIGKILL,
pending verification, scan-back idempotency across another restart, exactly
one correction sheet, the pickup/begin race and the proven-never-printed
auto-release after a fixture restart.
"""

import asyncio
import json
import shutil
import unittest
from pathlib import Path
from tempfile import mkdtemp

from demo import client, dual_bench, read_paper, wait_for_request
from spool import MAX_ACTIVE, MAX_JOBS, Job, RasterAssignment, Spool
from wire import exchange

DEVICES = [
    {"printer": "west", "socket": "/tmp/rework-west.sock", "paper": "/tmp/rework-west.ndjson"},
    {"printer": "east", "socket": "/tmp/rework-east.sock", "paper": "/tmp/rework-east.ndjson"},
]


def make_spool(tmp, rework=True):
    kwargs = {}
    if rework:
        kwargs["rework_state"] = str(Path(tmp) / "rework-state")
    return Spool("/tmp/rework-west.sock", 1.0, [dict(d) for d in DEVICES], **kwargs)


async def call(spool, message):
    return await spool.request(message, None)


class ReworkProtocolUnitTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = Path(mkdtemp(prefix="rework-unit-"))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    async def test_disabled_mode_does_not_expose_rework(self):
        spool = make_spool(self.tmp, rework=False)
        reply = await call(spool, {"op": "rework_begin", "job": "o",
                                   "replacement": "n", "label": "L", "printer": "east"})
        self.assertEqual(reply, {"ok": False, "error": "bad_request"})
        self.assertEqual(await call(spool, {"op": "rework_status", "job": "o"}),
                         {"ok": False, "error": "bad_request"})
        self.assertEqual(
            await call(spool, {"op": "rework_return", "job": "o", "printer": "west", "sheet": 1}),
            {"ok": False, "error": "bad_request"})

    async def test_begin_validation_and_unknown_originals(self):
        spool = make_spool(self.tmp)
        await call(spool, {"op": "submit", "job": "plain", "label": "PLAIN"})
        spool.jobs["kit-member"] = Job("kit-member", "K", kit="K1")
        spool.jobs["raster-job"] = Job(
            "raster-job", "LR1:1x1:aa",
            raster=RasterAssignment(sid="s", orientation="none", width=1, height=1,
                                    source_digest="aa"))
        spool.jobs["correction"] = Job("correction", "NEW", rework_role="replacement",
                                       rework_link="plain")
        spool.reworks["plain"] = {"replacement": "correction"}
        bad_messages = [
            {"op": "rework_begin", "job": "plain", "replacement": "n", "label": "L"},
            {"op": "rework_begin", "job": "plain", "replacement": "n", "label": "L",
             "printer": "east", "extra": 1},
            {"op": "rework_begin", "job": "plain", "replacement": "n", "label": "",
             "printer": "east"},
            {"op": "rework_begin", "job": "plain", "replacement": "n", "label": "L",
             "printer": "north"},
            {"op": "rework_begin", "job": "plain", "replacement": "n", "label": "L",
             "printer": "west!"},
            {"op": "rework_begin", "job": "plain", "replacement": "n", "label": "L",
             "printer": 3},
            {"op": "rework_begin", "job": "bad id", "replacement": "n", "label": "L",
             "printer": "east"},
        ]
        for message in bad_messages:
            self.assertEqual(await call(spool, message),
                             {"ok": False, "error": "bad_request"}, message)
        for job_id in ("ghost", "kit-member", "raster-job", "correction"):
            self.assertEqual(
                await call(spool, {"op": "rework_begin", "job": job_id,
                                   "replacement": f"new-{job_id}", "label": "L",
                                   "printer": "east"}),
                {"ok": False, "error": "unknown_job"}, job_id)

    async def test_begin_success_retry_conflict_and_submit_guard(self):
        spool = make_spool(self.tmp)
        await call(spool, {"op": "submit", "job": "o1", "label": "OLD LABEL"})
        begin = {"op": "rework_begin", "job": "o1", "replacement": "n1",
                 "label": "NEW LABEL", "printer": "east"}
        self.assertEqual(await call(spool, begin),
                         {"ok": True, "job": "o1", "replacement": "n1"})
        # Exact retry is the same result and consumes no extra slot.
        self.assertEqual(await call(spool, begin),
                         {"ok": True, "job": "o1", "replacement": "n1"})
        self.assertEqual(spool.active, 2)  # original + reserved correction
        self.assertEqual(len(spool.jobs), 2)
        self.assertEqual(spool.jobs["o1"].rework_role, "original")
        self.assertEqual(spool.jobs["n1"].rework_role, "replacement")
        self.assertEqual(spool.jobs["n1"].target, "east")
        self.assertNotIn("n1", spool.devices["east"].offered)
        # Any changed content conflicts.
        for patch in ({"label": "OTHER"}, {"replacement": "n2"}, {"printer": "west"}):
            changed = dict(begin, **patch)
            self.assertEqual(await call(spool, changed),
                             {"ok": False, "error": "job_conflict"}, patch)
        # The correction identity cannot enter through the ordinary submit.
        self.assertEqual(await call(spool, {"op": "submit", "job": "n1",
                                             "label": "NEW LABEL"}),
                         {"ok": False, "error": "job_conflict"})
        # The old order is locked at the pickup entrance.
        spool.physical["o1"] = {"printer": "west", "sheet": 1, "label": "OLD LABEL"}
        self.assertEqual(
            await call(spool, {"op": "pickup", "job": "o1", "printer": "west",
                               "sheet": 1, "collector": "c1"}),
            {"ok": False, "error": "rework_locked"})

    async def test_picked_up_takes_precedence_over_conflict_and_capacity(self):
        spool = make_spool(self.tmp)
        for i in range(MAX_ACTIVE):
            spool.jobs[f"j{i}"] = Job(f"j{i}", "L", target="west")
        spool.jobs["j0"].collector = "already-crew"
        spool.active = MAX_ACTIVE  # capacity would also reject
        # Replacement collides with an existing identity too.
        reply = await call(spool, {"op": "rework_begin", "job": "j0",
                                  "replacement": "j1", "label": "X", "printer": "east"})
        self.assertEqual(reply, {"ok": False, "error": "picked_up"})

    async def test_identity_conflict_before_capacity(self):
        spool = make_spool(self.tmp)
        for i in range(MAX_ACTIVE):
            spool.jobs[f"j{i}"] = Job(f"j{i}", "L", target="west")
        spool.active = MAX_ACTIVE
        reply = await call(spool, {"op": "rework_begin", "job": "j0",
                                  "replacement": "j1", "label": "X", "printer": "east"})
        self.assertEqual(reply, {"ok": False, "error": "job_conflict"})
        # Reusing the original number as the replacement also conflicts.
        reply = await call(spool, {"op": "rework_begin", "job": "j0",
                                  "replacement": "j0", "label": "X", "printer": "east"})
        self.assertEqual(reply, {"ok": False, "error": "job_conflict"})

    async def test_active_and_identity_limits(self):
        spool = make_spool(self.tmp)
        for i in range(MAX_ACTIVE):
            spool.jobs[f"a{i}"] = Job(f"a{i}", "L", target="west")
        spool.active = MAX_ACTIVE
        self.assertEqual(
            await call(spool, {"op": "rework_begin", "job": "a0",
                               "replacement": "anew", "label": "X", "printer": "east"}),
            {"ok": False, "error": "queue_full"})
        # The 512 retained identity cap is independent of the active count.
        spool2 = make_spool(self.tmp / "other")
        for i in range(MAX_JOBS):
            spool2.jobs[f"h{i}"] = Job(f"h{i}", "L", target="west")
        spool2.active = 0
        self.assertEqual(
            await call(spool2, {"op": "rework_begin", "job": "h0",
                               "replacement": "hnew", "label": "X", "printer": "east"}),
            {"ok": False, "error": "queue_full"})

    async def test_status_and_return_state_machine(self):
        spool = make_spool(self.tmp)
        await call(spool, {"op": "submit", "job": "o", "label": "OLD"})
        self.assertEqual(
            await call(spool, {"op": "rework_status", "job": "ghost"}),
            {"ok": False, "error": "unknown_rework"})
        self.assertEqual(
            await call(spool, {"op": "rework_return", "job": "ghost",
                               "printer": "west", "sheet": 1}),
            {"ok": False, "error": "unknown_rework"})
        await call(spool, {"op": "rework_begin", "job": "o", "replacement": "n",
                           "label": "NEW", "printer": "east"})
        self.assertEqual(await call(spool, {"op": "rework_status", "job": "o"}),
                         {"ok": True, "job": "o", "replacement": "n",
                          "state": "pending", "original": None})
        # No verified position yet: scan cannot proceed.
        self.assertEqual(
            await call(spool, {"op": "rework_return", "job": "o", "printer": "west",
                                "sheet": 1}),
            {"ok": False, "error": "not_ready"})
        # Paper evidence converges (watcher/index) -> return_required.
        spool.physical["o"] = {"printer": "west", "sheet": 7, "label": "OLD"}
        self.assertEqual(await call(spool, {"op": "rework_status", "job": "o"}),
                         {"ok": True, "job": "o", "replacement": "n",
                          "state": "return_required",
                          "original": {"printer": "west", "sheet": 7}})
        self.assertEqual(
            await call(spool, {"op": "rework_return", "job": "o", "printer": "east",
                                "sheet": 7}),
            {"ok": False, "error": "wrong_sheet"})
        self.assertEqual(
            await call(spool, {"op": "rework_return", "job": "o", "printer": "west",
                                "sheet": 8}),
            {"ok": False, "error": "wrong_sheet"})
        spool.devices["east"].online = True
        result = await call(spool, {"op": "rework_return", "job": "o",
                                    "printer": "west", "sheet": 7})
        self.assertEqual(result, {"ok": True, "job": "o", "printer": "west", "sheet": 7})
        # Exact retry reproduces the echo.
        self.assertEqual(
            await call(spool, {"op": "rework_return", "job": "o", "printer": "west",
                                "sheet": 7}), result)
        status = await call(spool, {"op": "rework_status", "job": "o"})
        self.assertEqual(status["state"], "released")
        self.assertTrue(spool.reworks["o"]["released"])
        # The correction was offered to its fixed printer only.
        self.assertIn("n", spool.devices["east"].offered)
        self.assertNotIn("n", spool.devices["west"].offered)
        self.assertEqual(spool.devices["east"].queue.qsize(), 1)

    async def test_snapshot_restores_jobs_records_and_slots(self):
        state_dir = self.tmp / "rw"
        spool = Spool("/tmp/rework-west.sock", 1.0, [dict(d) for d in DEVICES],
                      rework_state=str(state_dir))
        await call(spool, {"op": "submit", "job": "o", "label": "OLD"})
        await call(spool, {"op": "rework_begin", "job": "o", "replacement": "n",
                           "label": "NEW", "printer": "east"})
        spool.physical["o"] = {"printer": "west", "sheet": 2, "label": "OLD"}
        spool.reworks["o"]["original"] = {"printer": "west", "sheet": 2}
        spool.reworks["o"]["return_result"] = {
            "ok": True, "job": "o", "printer": "west", "sheet": 2}
        spool.reworks["o"]["returned"] = {"printer": "west", "sheet": 2}
        spool.reworks["o"]["released"] = True
        spool.reworks["o"]["release_reason"] = "returned"
        spool._save_rework_state()
        raw = json.loads((state_dir / "rework-state.json").read_text("utf-8"))
        self.assertEqual(set(raw["jobs"]), {"o", "n"})
        self.assertIn("o", raw["reworks"])

        restored = Spool("/tmp/rework-west.sock", 1.0, [dict(d) for d in DEVICES],
                         rework_state=str(state_dir))
        self.assertEqual(set(restored.jobs), {"o", "n"})
        self.assertEqual(restored.jobs["o"].rework_role, "original")
        self.assertEqual(restored.jobs["n"].rework_role, "replacement")
        self.assertEqual(restored.physical["o"],
                         {"printer": "west", "sheet": 2, "label": "OLD"})
        self.assertEqual(restored.active, 2)  # both slots still held
        record = restored.reworks["o"]
        self.assertTrue(record["released"])
        self.assertEqual(record["return_result"]["sheet"], 2)
        # An exact rework_begin retry after restart still returns the original
        # admission result instead of creating a second rework.
        self.assertEqual(
            restored.rework_begin({"op": "rework_begin", "job": "o",
                                   "replacement": "n", "label": "NEW",
                                   "printer": "east"}),
            {"ok": True, "job": "o", "replacement": "n"})
        self.assertEqual(
            restored.rework_begin({"op": "rework_begin", "job": "o",
                                   "replacement": "n2", "label": "NEW",
                                   "printer": "east"}),
            {"ok": False, "error": "job_conflict"})
        # A released replacement is not blocked after restore.
        self.assertFalse(restored._rework_job_blocked(restored.jobs["n"]))
        self.assertTrue(restored._rework_job_blocked(restored.jobs["o"]))


class ReworkRestartIntegrationTest(unittest.IsolatedAsyncioTestCase):
    async def _restart_spool(self, bench):
        bench.daemon.kill()
        await bench.daemon.wait()
        bench.daemon = None
        await bench.start_spool()

    async def test_locked_pending_restart_scan_retry_and_one_sheet(self):
        async with dual_bench(ack_timeout="0.6", start=("west", "east"),
                              rework_state=True) as bench:
            west_sock, east_sock = bench.specs["west"][0], bench.specs["east"][0]
            async with client(bench.spool_path) as dispatch, client(west_sock) as ctl:
                await ctl("fault", job="rw-old", hold="before", drop_ack=False)
                self.assertEqual(
                    (await dispatch("submit", job="rw-old", label="WRONG OLD"))["state"],
                    "queued")
                await wait_for_request(
                    lambda: exchange(west_sock, {"op": "observe", "job": "rw-old"}),
                    lambda r: r.get("phase") == "before_output")
                begin = await dispatch("rework_begin", job="rw-old",
                                       replacement="rw-new", label="RIGHT NEW",
                                       printer="east")
                self.assertEqual(begin, {"ok": True, "job": "rw-old",
                                          "replacement": "rw-new"})
                self.assertEqual(
                    await dispatch("pickup", job="rw-old", printer="west", sheet=1,
                                    collector="c1"),
                    {"ok": False, "error": "rework_locked"})

            # Sudden SIGKILL while the west gate stays held in the fixture.
            await self._restart_spool(bench)
            async with client(bench.spool_path) as dispatch:
                status = await dispatch("rework_status", job="rw-old")
                self.assertEqual(status["state"], "pending")
                self.assertIsNone(status["original"])
                self.assertEqual(
                    await dispatch("pickup", job="rw-old", printer="west", sheet=1,
                                    collector="c1"),
                    {"ok": False, "error": "rework_locked"})
                self.assertEqual((await dispatch("status", job="rw-new"))["state"],
                                 "queued")
                self.assertEqual([r["job"] for r in read_paper(bench.specs["east"][1])],
                                 [])

                # Release the old gate: the sheet exists and becomes evidence.
            async with client(west_sock) as ctl2:
                await ctl2("release", job="rw-old")
            await wait_for_request(
                lambda: dispatch_status(bench, "rw-old"),
                lambda r: r.get("state") == "printed")
            async with client(bench.spool_path) as dispatch:
                required = await wait_for_request(
                    lambda: dispatch("rework_status", job="rw-old"),
                    lambda r: r.get("state") == "return_required")
                self.assertEqual(required["original"], {"printer": "west", "sheet": 1})
                self.assertEqual(
                    await dispatch("rework_return", job="rw-old", printer="east",
                                    sheet=1),
                    {"ok": False, "error": "wrong_sheet"})
                scan = await dispatch("rework_return", job="rw-old", printer="west",
                                      sheet=1)
                self.assertEqual(scan, {"ok": True, "job": "rw-old",
                                        "printer": "west", "sheet": 1})
                done = await wait_for_request(
                    lambda: dispatch("status", job="rw-new"),
                    lambda r: r.get("state") == "printed")
                self.assertEqual(done["receipt"], {"printer": "east", "sheet": 1})

            # Kill again after the scan/commit; the retry must be identical and
            # the correction must not duplicate.
            await self._restart_spool(bench)
            async with client(bench.spool_path) as dispatch:
                self.assertEqual(
                    await dispatch("rework_return", job="rw-old", printer="west",
                                    sheet=1), scan)
                self.assertEqual(
                    (await dispatch("rework_status", job="rw-old"))["state"],
                    "released")
                done = await wait_for_request(
                    lambda: dispatch("status", job="rw-new"),
                    lambda r: r.get("state") == "printed")
                self.assertEqual(done["receipt"], {"printer": "east", "sheet": 1})
                self.assertEqual(
                    await dispatch("pickup", job="rw-old", printer="west", sheet=1,
                                    collector="c9"),
                    {"ok": False, "error": "rework_locked"})
                # Winning collector race on the correction's own east sheet.
                async with client(bench.spool_path) as first, \
                        client(bench.spool_path) as second:
                    results = await asyncio.gather(
                        first("pickup", job="rw-new", printer="east", sheet=1,
                              collector="win"),
                        second("pickup", job="rw-new", printer="east", sheet=1,
                               collector="lose"))
                winners = [r for r in results if r.get("ok")]
                losers = [r for r in results if not r.get("ok")]
                self.assertEqual(len(winners), 1)
                self.assertEqual(losers, [{"ok": False, "error": "picked_up"}])
                winner = winners[0]
                retry = await dispatch("pickup", job="rw-new", printer="east", sheet=1,
                                       collector=winner["collector"])
                self.assertEqual(retry, winner)

            east_rows = read_paper(bench.specs["east"][1])
            west_rows = read_paper(bench.specs["west"][1])
            self.assertEqual([r["job"] for r in east_rows].count("rw-new"), 1)
            self.assertEqual([r["job"] for r in west_rows].count("rw-old"), 1)
            self.assertEqual([r["job"] for r in east_rows].count("rw-old"), 0)

    async def test_begin_and_first_pickup_race_has_one_winner(self):
        async with dual_bench(ack_timeout="0.6", start=("west", "east"),
                              rework_state=True) as bench:
            async with client(bench.spool_path) as dispatch:
                await dispatch("submit", job="race-old", label="RACE OLD")
                await wait_for_request(
                    lambda: dispatch("status", job="race-old"),
                    lambda r: r.get("state") == "printed")
                receipt = (await dispatch("status", job="race-old"))["receipt"]
                self.assertEqual(receipt["printer"], "west")
                sheet = receipt["sheet"]
                async with client(bench.spool_path) as begin_conn, \
                        client(bench.spool_path) as pick_conn:
                    outcomes = await asyncio.gather(
                        begin_conn("rework_begin", job="race-old",
                                   replacement="race-new", label="RACE NEW",
                                   printer="east"),
                        pick_conn("pickup", job="race-old", printer="west",
                                   sheet=sheet, collector="race-crew"),
                    )
                begin_reply, pickup_reply = outcomes
                if begin_reply.get("ok"):
                    self.assertEqual(begin_reply,
                                     {"ok": True, "job": "race-old",
                                      "replacement": "race-new"})
                    self.assertEqual(pickup_reply,
                                     {"ok": False, "error": "rework_locked"})
                else:
                    self.assertEqual(begin_reply,
                                     {"ok": False, "error": "picked_up"})
                    self.assertEqual(pickup_reply["ok"], True)
                    self.assertEqual(pickup_reply["collector"], "race-crew")

    async def test_fixture_restart_without_paper_auto_releases(self):
        async with dual_bench(ack_timeout="0.6", start=("west", "east"),
                              rework_state=True) as bench:
            west_sock = bench.specs["west"][0]
            async with client(bench.spool_path) as dispatch, client(west_sock) as ctl:
                await ctl("fault", job="gone-old", hold="before", drop_ack=False)
                await dispatch("submit", job="gone-old", label="GONE OLD")
                await wait_for_request(
                    lambda: exchange(west_sock, {"op": "observe", "job": "gone-old"}),
                    lambda r: r.get("phase") == "before_output")
                await dispatch("rework_begin", job="gone-old",
                               replacement="gone-new", label="GONE NEW",
                               printer="east")
            # Kill the fixture holding the before-output gate, then restart it
            # on the same (empty for this job) journal.
            await bench.stop_printer("west")
            await asyncio.sleep(0.15)
            await bench.start_printer("west")
            async with client(bench.spool_path) as dispatch:
                status = await wait_for_request(
                    lambda: dispatch("rework_status", job="gone-old"),
                    lambda r: r.get("state") == "released", seconds=10)
                self.assertIsNone(status["original"])
                old = await wait_for_request(
                    lambda: dispatch("status", job="gone-old"),
                    lambda r: r.get("state") == "canceled")
                self.assertIsNone(old["receipt"])
                new = await wait_for_request(
                    lambda: dispatch("status", job="gone-new"),
                    lambda r: r.get("state") == "printed")
                self.assertEqual(new["receipt"], {"printer": "east", "sheet": 1})
            self.assertEqual(read_paper(bench.specs["west"][1]), [])
            self.assertEqual(
                [r["job"] for r in read_paper(bench.specs["east"][1])],
                ["gone-new"])


    async def test_plain_collected_job_identity_and_collector_survive_restart(self):
        async with dual_bench(ack_timeout="0.6", start=("west", "east"),
                              rework_state=True) as bench:
            async with client(bench.spool_path) as dispatch:
                await dispatch("submit", job="plain-keep", label="PLAIN KEEP")
                done = await wait_for_request(
                    lambda: dispatch("status", job="plain-keep"),
                    lambda r: r.get("state") == "printed")
                self.assertEqual(done["receipt"], {"printer": "west", "sheet": 1})
                won = await dispatch("pickup", job="plain-keep", printer="west",
                                     sheet=1, collector="keeper-1")
                self.assertEqual(won, {"ok": True, "job": "plain-keep",
                                        "printer": "west", "sheet": 1,
                                        "collector": "keeper-1"})

            # Sudden spool exit and restart on the same rework directory/books.
            await self._restart_spool(bench)
            async with client(bench.spool_path) as dispatch:
                status = await dispatch("status", job="plain-keep")
                self.assertEqual(status["state"], "printed")
                self.assertEqual(status["receipt"], {"printer": "west", "sheet": 1})
                # The winning collector's retry is still the same success.
                retry = await dispatch("pickup", job="plain-keep", printer="west",
                                        sheet=1, collector="keeper-1")
                self.assertEqual(retry, won)
                # Another collector is still rejected.
                self.assertEqual(
                    await dispatch("pickup", job="plain-keep", printer="west",
                                    sheet=1, collector="keeper-2"),
                    {"ok": False, "error": "picked_up"})
                # The identity is not reported unknown after restart.
                self.assertNotEqual(
                    await dispatch("status", job="plain-keep"),
                    {"ok": False, "error": "unknown_job"})


async def dispatch_status(bench, job):
    async with client(bench.spool_path) as dispatch:
        return await dispatch("status", job=job)


if __name__ == "__main__":
    unittest.main()
