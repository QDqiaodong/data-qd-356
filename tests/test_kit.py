import asyncio
import unittest

from demo import bench, client, dual_bench, read_paper, wait_for_request
from spool import MAX_ACTIVE, Spool
from wire import exchange


def kit(kit_id, *pairs):
    return {"op": "kit_submit", "kit": kit_id,
            "parts": [{"job": job, "label": text} for job, text in pairs]}


def paper_rows(bench, name):
    path = bench.specs[name][1]
    return read_paper(path) if path.exists() else []


def jobs_on(bench, name):
    return [row["job"] for row in paper_rows(bench, name)]


async def observe(device_path, job, phase, seconds=15):
    return await wait_for_request(
        lambda: exchange(device_path, {"op": "observe", "job": job}),
        lambda reply: reply.get("phase") == phase,
        seconds=seconds,
    )


async def wait_paper_empty_settles(bench, name, seconds=4):
    # Confirm no paper is produced for a held device once the dust settles.
    async with asyncio.timeout(seconds):
        last = None
        stable = 0
        while stable < 5:
            current = jobs_on(bench, name)
            stable = stable + 1 if current == last else 0
            last = current
            await asyncio.sleep(0.05)
        return last


async def bring_east_online(dispatch):
    # Wait for the supervisor to mark east reachable. A switch is not used
    # because it would migrate a pending kit and force an unwanted reprint.
    async with asyncio.timeout(8):
        while True:
            reply = await dispatch("printers")
            states = {entry["printer"]: entry["online"]
                      for entry in reply["printers"]}
            if states.get("east"):
                return
            await asyncio.sleep(0.02)


async def wait_kit(dispatch, kit_id, state="printed", seconds=8):
    async with asyncio.timeout(seconds):
        while True:
            reply = await dispatch("kit_status", kit=kit_id)
            if reply.get("state") == state:
                return reply
            await asyncio.sleep(0.02)


class KitValidationTest(unittest.IsolatedAsyncioTestCase):
    async def test_bad_request_shapes(self):
        async with dual_bench() as bench:
            async with client(bench.spool_path) as dispatch:
                good = [{"job": "a", "label": "A"}, {"job": "b", "label": "B"}]
                bad_cases = [
                    {"op": "kit_submit", "parts": good},
                    {"op": "kit_submit", "kit": "k1"},
                    {"op": "kit_submit", "kit": "k1", "parts": good, "x": 1},
                    {"op": "kit_submit", "kit": "k1", "parts": []},
                    {"op": "kit_submit", "kit": "k1", "parts": [{"job": "a"}]},
                    {"op": "kit_submit", "kit": "k1",
                     "parts": [{"job": "a", "label": "A"}]},
                    {"op": "kit_submit", "kit": "k1",
                     "parts": [{"job": "a", "label": "A"}] * 9},
                    {"op": "kit_submit", "kit": "k1",
                     "parts": [{"job": "a", "label": "A"},
                               {"job": "a", "label": "B"}]},
                    {"op": "kit_submit", "kit": "k1",
                     "parts": [{"job": "a", "label": "A"},
                               {"job": "b!", "label": "B"}]},
                    {"op": "kit_submit", "kit": "k1",
                     "parts": [{"job": "a", "label": "A"},
                               {"job": "b", "label": "bad\nlabel"}]},
                    {"op": "kit_status"},
                    {"op": "kit_pickup", "kit": "k1", "printer": "west",
                     "first": 1, "count": 2},
                ]
                for message in bad_cases:
                    self.assertEqual(
                        await dispatch(**message) if "op" in message else message,
                        {"ok": False, "error": "bad_request"},
                        f"should reject {message}",
                    )

    async def test_unknown_kit_on_status_and_pickup(self):
        async with dual_bench() as bench:
            async with client(bench.spool_path) as dispatch:
                self.assertEqual(await dispatch("kit_status", kit="ghost"),
                                 {"ok": False, "error": "unknown_kit"})
                self.assertEqual(
                    await dispatch("kit_pickup", kit="ghost", printer="west",
                                   first=1, count=2, collector="c"),
                    {"ok": False, "error": "unknown_kit"},
                )


class KitHappyPathTest(unittest.IsolatedAsyncioTestCase):
    async def test_kit_prints_contiguous_and_pickup_race(self):
        async with dual_bench() as bench:
            west = bench.specs["west"][0]
            async with client(bench.spool_path) as dispatch:
                reply = await dispatch(**kit("K1", ("k-a", "FACE"),
                                              ("k-b", "BOX"), ("k-c", "STUB")))
                self.assertEqual(reply, {"ok": True, "kit": "K1", "state": "pending",
                                         "receipt": None, "spoiled": []})
                done = await wait_kit(dispatch, "K1")
                self.assertEqual(done["receipt"],
                                 {"printer": "west", "first": 1, "count": 3})
                # The journal still identifies every sheet by original job/label.
                rows = paper_rows(bench, "west")
                self.assertEqual(
                    [(r["job"], r["label"], r["sheet"]) for r in rows],
                    [("k-a", "FACE", 1), ("k-b", "BOX", 2), ("k-c", "STUB", 3)],
                )
                # Member jobs are ordinary identities with their own receipts.
                for job_id, sheet in (("k-a", 1), ("k-b", 2), ("k-c", 3)):
                    status = await dispatch("status", job=job_id)
                    self.assertEqual(status["state"], "printed")
                    self.assertEqual(status["receipt"],
                                     {"printer": "west", "sheet": sheet})

                # Old single-sheet entrance refuses every kit member.
                for job_id in ("k-a", "k-b", "k-c"):
                    self.assertEqual(
                        await dispatch("pickup", job=job_id, printer="west",
                                       sheet=1, collector="c"),
                        {"ok": False, "error": "kit_only"},
                    )

                # Not ready cannot happen once printed; exercise wrong ranges.
                self.assertEqual(
                    await dispatch("kit_pickup", kit="K1", printer="east",
                                   first=1, count=3, collector="crew-1"),
                    {"ok": False, "error": "wrong_sheet"})
                self.assertEqual(
                    await dispatch("kit_pickup", kit="K1", printer="west",
                                   first=2, count=3, collector="crew-1"),
                    {"ok": False, "error": "wrong_sheet"})
                self.assertEqual(
                    await dispatch("kit_pickup", kit="K1", printer="west",
                                   first=1, count=2, collector="crew-1"),
                    {"ok": False, "error": "wrong_sheet"})

                winner = {
                    "ok": True, "kit": "K1", "printer": "west",
                    "first": 1, "count": 3, "collector": "crew-1",
                }
                async with client(bench.spool_path) as c1, \
                        client(bench.spool_path) as c2:
                    results = await asyncio.gather(
                        c1("kit_pickup", kit="K1", printer="west", first=1,
                           count=3, collector="crew-1"),
                        c2("kit_pickup", kit="K1", printer="west", first=1,
                           count=3, collector="crew-2"),
                    )
                self.assertIn(winner, results)
                self.assertIn({"ok": False, "error": "picked_up"}, results)

                # Exact winner retry reproduces the same success.
                self.assertEqual(
                    await dispatch("kit_pickup", kit="K1", printer="west",
                                   first=1, count=3, collector="crew-1"),
                    winner)
                # Another collector scanning the same correct kit is refused.
                self.assertEqual(
                    await dispatch("kit_pickup", kit="K1", printer="west",
                                   first=1, count=3, collector="crew-9"),
                    {"ok": False, "error": "picked_up"})

    async def test_idempotent_retry_and_conflict(self):
        async with dual_bench() as bench:
            async with client(bench.spool_path) as dispatch:
                first = await dispatch(**kit("K2", ("m1", "L1"), ("m2", "L2")))
                again = await dispatch(**kit("K2", ("m1", "L1"), ("m2", "L2")))
                self.assertEqual(first, again)
                # Same kit number, different content.
                self.assertEqual(
                    await dispatch(**kit("K2", ("m1", "L1"), ("m2", "OTHER"))),
                    {"ok": False, "error": "job_conflict"})
                self.assertEqual(
                    await dispatch(**kit("K2", ("m1", "L1"), ("m3", "L3"))),
                    {"ok": False, "error": "job_conflict"})
                # An occupied member cannot become a normal loose job.
                self.assertEqual(
                    await dispatch("submit", job="m1", label="WHATEVER"),
                    {"ok": False, "error": "job_conflict"})
                # Reusing the member's own label is the idempotent replay: it
                # returns the job's current state, which may already have
                # advanced to printing/printed while the fast kit drain runs.
                replay = await dispatch("submit", job="m1", label="L1")
                self.assertTrue(replay["ok"])
                self.assertEqual(replay["job"], "m1")
                self.assertIn(replay["state"],
                              ("queued", "printing", "printed", "uncertain"))
                if replay["state"] == "printed":
                    self.assertIsNotNone(replay["receipt"])
                else:
                    self.assertIsNone(replay["receipt"])

    async def test_capacity_one_unfinished_kit_and_active_slots(self):
        async with dual_bench(ack_timeout="5") as bench:
            west = bench.specs["west"][0]
            async with client(bench.spool_path) as dispatch, client(west) as ctl:
                await ctl("fault", job="p1", hold="before", drop_ack=False)
                await dispatch(**kit("KB", ("p1", "P1"), ("p2", "P2"),
                                     ("p3", "P3")))
                await observe(west, "p1", "before_output")
                # Only one unfinished kit at a time.
                self.assertEqual(
                    await dispatch(**kit("KC", ("q1", "Q1"), ("q2", "Q2"))),
                    {"ok": False, "error": "queue_full"})
                # Three slots stay held by the unfinished kit.
                self.assertEqual((await dispatch("health"))["active"], 3)
                for index in range(MAX_ACTIVE - 3):
                    self.assertEqual(
                        (await dispatch("submit", job=f"n{index}", label="N"))["state"],
                        "queued")
                self.assertEqual(
                    await dispatch("submit", job="overflow", label="N"),
                    {"ok": False, "error": "queue_full"})
                await ctl("release", job="p1")
                await wait_kit(dispatch, "KB")
                # The kit's three slots return together at completion, so the
                # queued ordinary jobs now drain and active falls below the cap.
                await wait_for_request(lambda: dispatch("health"),
                                       lambda r: r["active"] <= MAX_ACTIVE - 3)
                await wait_for_request(lambda: dispatch("health"),
                                       lambda r: r["active"] == 0)
                # After completion another kit is admissible.
                second = await dispatch(**kit("KD", ("d1", "D1"), ("d2", "D2")))
                self.assertEqual(second["state"], "pending")
                await wait_kit(dispatch, "KD")


class KitStuckRestartTest(unittest.IsolatedAsyncioTestCase):
    async def test_prefix_kept_after_restart_completes_contiguous_kit(self):
        async with dual_bench() as bench:
            west = bench.specs["west"][0]
            async with client(bench.spool_path) as dispatch, client(west) as ctl:
                await ctl("fault", job="s2", hold="before", drop_ack=False)
                await dispatch(**kit("KS", ("s1", "S1"), ("s2", "S2"),
                                     ("s3", "S3")))
                await observe(west, "s2", "before_output")
                # First sheet already sits in the journal; nothing is collectible.
                self.assertEqual(jobs_on(bench, "west"), ["s1"])
                self.assertEqual(
                    (await dispatch("kit_status", kit="KS"))["state"], "pending")
                self.assertEqual(
                    await dispatch("pickup", job="s1", printer="west",
                                   sheet=1, collector="c"),
                    {"ok": False, "error": "kit_only"})
                self.assertEqual(
                    await dispatch("kit_pickup", kit="KS", printer="west",
                                   first=1, count=3, collector="c"),
                    {"ok": False, "error": "not_ready"})

                await bench.stop_printer("west")
                await asyncio.sleep(0.15)
                await bench.start_printer("west")
                done = await wait_kit(dispatch, "KS")
                # Keep-prefix recovery: sheets 1..3 stay one contiguous range.
                self.assertEqual(done["receipt"],
                                 {"printer": "west", "first": 1, "count": 3})
                self.assertEqual(done["spoiled"], [])
                rows = paper_rows(bench, "west")
                self.assertEqual([r["job"] for r in rows], ["s1", "s2", "s3"])
                self.assertEqual([r["sheet"] for r in rows], [1, 2, 3])
                self.assertEqual(
                    await dispatch("kit_pickup", kit="KS", printer="west",
                                   first=1, count=3, collector="crew-1"),
                    {"ok": True, "kit": "KS", "printer": "west", "first": 1,
                     "count": 3, "collector": "crew-1"})

    async def test_dropped_ack_on_last_sheet_still_delivers(self):
        async with dual_bench() as bench:
            west = bench.specs["west"][0]
            async with client(bench.spool_path) as dispatch, client(west) as ctl:
                await ctl("fault", job="z2", hold="after", drop_ack=True)
                await dispatch(**kit("KZ", ("z1", "Z1"), ("z2", "Z2")))
                await observe(west, "z2", "after_output")
                done = await wait_kit(dispatch, "KZ")
                # The last sheet physically exists; the journal delivers even
                # though the device acknowledgement never comes back.
                self.assertEqual(done["receipt"],
                                 {"printer": "west", "first": 1, "count": 2})
                self.assertEqual(jobs_on(bench, "west"), ["z1", "z2"])


class KitSpoilTest(unittest.IsolatedAsyncioTestCase):
    async def test_switch_spoils_prefix_and_reprints_full_kit(self):
        async with dual_bench() as bench:
            west, east = bench.specs["west"][0], bench.specs["east"][0]
            async with client(bench.spool_path) as dispatch, client(west) as ctl:
                await ctl("fault", job="w2", hold="before", drop_ack=False)
                await dispatch(**kit("KW", ("w1", "W1"), ("w2", "W2"),
                                     ("w3", "W3")))
                await observe(west, "w2", "before_output")
                self.assertEqual(jobs_on(bench, "west"), ["w1"])

                await bench.start_printer("east")
                self.assertEqual(await dispatch("switch", printer="east"),
                                 {"ok": True, "printer": "east"})
                done = await wait_kit(dispatch, "KW")
                # The west prefix is voided; the complete kit reprints on east.
                self.assertEqual(done["receipt"],
                                 {"printer": "east", "first": 1, "count": 3})
                self.assertEqual(done["spoiled"],
                                 [{"printer": "west", "first": 1, "count": 1}])
                self.assertEqual(jobs_on(bench, "east"), ["w1", "w2", "w3"])
                # The physical world contains only the spoiled prefix plus the
                # final kit range; no extra kit sheets.
                self.assertEqual(jobs_on(bench, "west"), ["w1"])
                # The spoiled range itself cannot be collected.
                self.assertEqual(
                    await dispatch("kit_pickup", kit="KW", printer="west",
                                   first=1, count=1, collector="c"),
                    {"ok": False, "error": "wrong_sheet"})
                ok = await dispatch("kit_pickup", kit="KW", printer="east",
                                    first=1, count=3, collector="crew-1")
                self.assertTrue(ok["ok"])

    async def test_switch_without_paper_has_no_spoiled_range(self):
        async with dual_bench() as bench:
            west, east = bench.specs["west"][0], bench.specs["east"][0]
            async with client(bench.spool_path) as dispatch, client(west) as ctl:
                await ctl("fault", job="b1", hold="before", drop_ack=False)
                await dispatch(**kit("KB2", ("b1", "B1"), ("b2", "B2")))
                await observe(west, "b1", "before_output")
                await bench.start_printer("east")
                await dispatch("switch", printer="east")
                done = await wait_kit(dispatch, "KB2")
                self.assertEqual(done["spoiled"], [])
                self.assertEqual(done["receipt"],
                                 {"printer": "east", "first": 1, "count": 2})
                self.assertEqual(jobs_on(bench, "west"), [])

    async def test_second_switch_keeps_a_single_spoiled_prefix(self):
        # A voided prefix must never accumulate into a second spoiled range;
        # each migration replaces the single spoiled slot of the same kit.
        async with dual_bench() as bench:
            west, east = bench.specs["west"][0], bench.specs["east"][0]
            await bench.start_printer("east")
            async with (client(bench.spool_path) as dispatch,
                        client(west) as west_ctl, client(east) as east_ctl):
                await bring_east_online(dispatch)
                # Hold the kit on west after its first sheet.
                await west_ctl("fault", job="v2", hold="before", drop_ack=False)
                await dispatch(**kit("KV", ("v1", "V1"), ("v2", "V2"),
                                     ("v3", "V3")))
                await observe(west, "v2", "before_output")

                # Pre-arm the same hold on east, then migrate: east prints v1
                # and stops at v2, producing a second partial prefix.
                await east_ctl("fault", job="v2", hold="before", drop_ack=False)
                await dispatch("switch", printer="east")
                await observe(east, "v2", "before_output")
                mid = await dispatch("kit_status", kit="KV")
                self.assertEqual(mid["state"], "pending")

                # Migrate back to west. The west fault is released so the full
                # reprint completes; still only one spoiled slot is reported.
                await west_ctl("release", job="v2")
                await dispatch("switch", printer="west")
                done = await wait_kit(dispatch, "KV")
                self.assertEqual(len(done["spoiled"]), 1,
                                 "a kit reports at most one spoiled prefix")
                self.assertEqual(done["receipt"]["printer"], "west")
                self.assertEqual(jobs_on(bench, "west")[-3:],
                                 ["v1", "v2", "v3"])


class RushRoutingTest(unittest.IsolatedAsyncioTestCase):
    async def test_rush_uses_other_printer_while_kit_blocks_west(self):
        async with dual_bench() as bench:
            west, east = bench.specs["west"][0], bench.specs["east"][0]
            await bench.start_printer("east")
            async with client(bench.spool_path) as dispatch, client(west) as ctl:
                await bring_east_online(dispatch)
                await ctl("fault", job="r2", hold="before", drop_ack=False)
                await dispatch(**kit("KR", ("r1", "R1"), ("r2", "R2"),
                                     ("r3", "R3")))
                await observe(west, "r2", "before_output")
                # A normal job follows ordinary dispatch and queues behind west.
                normal = await dispatch("submit", job="plain", label="PLAIN")
                self.assertEqual(normal["state"], "queued")
                # The rush must physically come out of the free east printer.
                rush = await dispatch("submit", job="urgent", label="URGENT",
                                      priority="rush")
                self.assertEqual(rush["state"], "queued")
                rush_done = await wait_for_request(
                    lambda: dispatch("status", job="urgent"),
                    lambda r: r["state"] == "printed")
                self.assertEqual(rush_done["receipt"]["printer"], "east")
                self.assertEqual(jobs_on(bench, "east"), ["urgent"])
                self.assertEqual(jobs_on(bench, "west"), ["r1"])

                # Freeing west drains the kit first and then the queued normal
                # job, preserving submission order on that printer.
                await ctl("release", job="r2")
                await wait_kit(dispatch, "KR")
                plain_done = await wait_for_request(
                    lambda: dispatch("status", job="plain"),
                    lambda r: r["state"] == "printed")
                self.assertEqual(plain_done["receipt"]["printer"], "west")
                self.assertEqual(jobs_on(bench, "west"),
                                 ["r1", "r2", "r3", "plain"])

    async def test_rush_stays_when_other_printer_has_earlier_work(self):
        async with dual_bench() as bench:
            west, east = bench.specs["west"][0], bench.specs["east"][0]
            await bench.start_printer("east")
            async with (client(bench.spool_path) as dispatch,
                        client(west) as west_ctl,
                        client(east) as east_ctl):
                await bring_east_online(dispatch)
                # An earlier rush parks an ordinary pending job on east and is
                # held there before any paper comes out. The fault is registered
                # before the job is submitted, so once the phase leaves "unseen"
                # it can only be waiting at the before-output gate.
                await east_ctl("fault", job="early", hold="before",
                               drop_ack=False)
                await dispatch("submit", job="early", label="EARLY",
                               priority="rush")
                await observe(east, "early", "before_output")
                self.assertEqual(jobs_on(bench, "east"), [])

                # A kit now occupies the west dispatch printer.
                await west_ctl("fault", job="g2", hold="before", drop_ack=False)
                await dispatch(**kit("KG", ("g1", "G1"), ("g2", "G2")))
                await observe(west, "g2", "before_output")

                # East is reachable but already holds an earlier pending job,
                # so this rush follows normal dispatch and stays at west.
                rush = await dispatch("submit", job="rush2", label="R2",
                                      priority="rush")
                self.assertEqual(rush["state"], "queued")
                # Give the worker a chance to dispatch; the held east job must
                # keep east empty while rush2 waits at the blocked west printer.
                await wait_paper_empty_settles(bench, "east")
                status = await dispatch("status", job="rush2")
                self.assertIn(status["state"], ("queued", "printing"))
                self.assertIsNone(status["receipt"])

                # Releasing everything drains in order: the kit then rush2 on
                # west, and the earlier rush on east.
                await east_ctl("release", job="early")
                await west_ctl("release", job="g2")
                await wait_kit(dispatch, "KG")
                await wait_for_request(lambda: dispatch("status", job="rush2"),
                                       lambda r: r["state"] == "printed")
                self.assertEqual(jobs_on(bench, "east"), ["early"])
                self.assertEqual(jobs_on(bench, "west"),
                                 ["g1", "g2", "rush2"])

    async def test_rush_validation_and_single_device_rejection(self):
        async with dual_bench() as bench:
            async with client(bench.spool_path) as dispatch:
                self.assertEqual(
                    await dispatch("submit", job="bad", label="B",
                                   priority="express"),
                    {"ok": False, "error": "bad_request"})


class UnitRoutingTest(unittest.IsolatedAsyncioTestCase):
    def _spool(self):
        devices = [
            {"printer": "west", "socket": "/tmp/w.sock", "paper": "/tmp/w.ndjson"},
            {"printer": "east", "socket": "/tmp/e.sock", "paper": "/tmp/e.ndjson"},
        ]
        spool = Spool("/tmp/w.sock", 1.0, devices)
        spool.devices["east"].online = True
        return spool

    def test_rush_prefers_reachable_idle_other_device(self):
        spool = self._spool()
        self.assertEqual(spool._rush_target(), "east")

    def test_rush_falls_back_when_other_device_busy_or_offline(self):
        spool = self._spool()
        from spool import Job
        spool.jobs["j"] = Job("j", "L", target="east")
        self.assertEqual(spool._rush_target(), "west")
        spool.jobs.clear()
        spool.devices["east"].online = False
        self.assertEqual(spool._rush_target(), "west")


class SingleDeviceRejectionTest(unittest.IsolatedAsyncioTestCase):
    async def test_kit_and_rush_protocol_absent_in_single_device_mode(self):
        async with bench() as (spool, _printer, _paper), client(spool) as dispatch:
            self.assertEqual(
                await dispatch("kit_submit", kit="K", parts=[
                    {"job": "a", "label": "A"}, {"job": "b", "label": "B"}]),
                {"ok": False, "error": "bad_request"})
            self.assertEqual(await dispatch("kit_status", kit="K"),
                             {"ok": False, "error": "bad_request"})
            self.assertEqual(
                await dispatch("kit_pickup", kit="K", printer="west",
                               first=1, count=2, collector="c"),
                {"ok": False, "error": "bad_request"})
            self.assertEqual(
                await dispatch("submit", job="r", label="R", priority="rush"),
                {"ok": False, "error": "bad_request"})
            self.assertEqual(await dispatch("printers"),
                             {"ok": False, "error": "bad_request"})
            # The original single-device entrance is untouched.
            self.assertEqual(
                (await dispatch("submit", job="plain", label="PLAIN"))["state"],
                "queued")


class CompletedKitTest(unittest.IsolatedAsyncioTestCase):
    async def test_resubmit_after_completion_returns_same_result_and_pickup(self):
        async with dual_bench() as bench:
            async with client(bench.spool_path) as dispatch:
                await dispatch(**kit("KK", ("c1", "C1"), ("c2", "C2")))
                done = await wait_kit(dispatch, "KK")
                # An identical resubmit is a pure retry of the same finished kit.
                again = await dispatch(**kit("KK", ("c1", "C1"), ("c2", "C2")))
                self.assertEqual(again, done)
                receipt = done["receipt"]
                self.assertEqual(
                    await dispatch("kit_pickup", kit="KK",
                                   printer=receipt["printer"],
                                   first=receipt["first"], count=receipt["count"],
                                   collector="crew-1"),
                    {"ok": True, "kit": "KK", **receipt, "collector": "crew-1"})


if __name__ == "__main__":
    unittest.main()
