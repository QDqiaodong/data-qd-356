import asyncio
import json
import subprocess
import unittest
from pathlib import Path

from demo import client, dual_bench, read_paper, wait_for_request
from spool import MAX_ACTIVE, MAX_JOBS, Job, Spool
from wire import close, exchange, receive


class ReconcileUnitTest(unittest.IsolatedAsyncioTestCase):
    def _spool(self):
        devices = [
            {"printer": "west", "socket": "/tmp/w.sock", "paper": "/tmp/w.ndjson"},
            {"printer": "east", "socket": "/tmp/e.sock", "paper": "/tmp/e.ndjson"},
        ]
        return Spool("/tmp/w.sock", 1.0, devices)

    def test_restart_reoffers_a_job_still_marked_in_flight(self):
        spool = self._spool()
        west = spool.devices["west"]
        job = Job("j", "LABEL", target="west", in_flight=True, state="printing")
        spool.jobs["j"] = job
        # A new process generation must not strand a job that the spool still
        # believes is in flight with the dead process.
        spool._mark_online(west)
        self.assertFalse(job.in_flight)
        self.assertIn("j", west.offered)
        self.assertEqual(west.queue.qsize(), 1)

    def test_restart_skips_a_job_whose_paper_already_exists(self):
        spool = self._spool()
        west = spool.devices["west"]
        job = Job("j", "LABEL", target="west")
        spool.jobs["j"] = job
        spool.physical["j"] = {"printer": "west", "sheet": 1, "label": "LABEL"}
        spool._mark_online(west)
        self.assertEqual(west.queue.qsize(), 0)
        self.assertNotIn("j", west.offered)

    def test_pickup_first_scan_wins_and_wrong_scan_does_not_reserve(self):
        spool = self._spool()
        job = Job("j", "LABEL", target="west")
        spool.jobs["j"] = job
        spool.physical["j"] = {"printer": "west", "sheet": 1, "label": "LABEL"}
        # A wrong-sheet scan must not claim the job.
        self.assertEqual(
            spool.pickup({"op": "pickup", "job": "j", "printer": "east",
                          "sheet": 1, "collector": "crew-1"}),
            {"ok": False, "error": "wrong_sheet"},
        )
        self.assertIsNone(job.collector)
        ok = spool.pickup({"op": "pickup", "job": "j", "printer": "west",
                           "sheet": 1, "collector": "crew-1"})
        self.assertEqual(ok, {"ok": True, "job": "j", "printer": "west",
                              "sheet": 1, "collector": "crew-1"})
        self.assertEqual(
            spool.pickup({"op": "pickup", "job": "j", "printer": "west",
                          "sheet": 1, "collector": "crew-2"}),
            {"ok": False, "error": "picked_up"},
        )
        # The winning collector's retry is idempotent.
        self.assertEqual(
            spool.pickup({"op": "pickup", "job": "j", "printer": "west",
                          "sheet": 1, "collector": "crew-1"}),
            ok,
        )


def jobs_on_paper(bench, name):
    path = bench.specs[name][1]
    if not path.exists():
        return []
    return [row["job"] for row in read_paper(path)]


def paper_rows(bench, name):
    path = bench.specs[name][1]
    return read_paper(path) if path.exists() else []


def all_paper_jobs(bench):
    return jobs_on_paper(bench, "west") + jobs_on_paper(bench, "east")


async def observe(device_path, job, phase):
    return await wait_for_request(
        lambda: exchange(device_path, {"op": "observe", "job": job}),
        lambda reply: reply.get("phase") == phase,
    )


class FixtureTokenTest(unittest.IsolatedAsyncioTestCase):
    async def test_replayed_token_ejects_only_once(self):
        async with dual_bench() as bench:
            west = bench.specs["west"][0]
            async with client(west) as ctl:
                first = await exchange(west, {
                    "op": "print", "job": "tok", "label": "T", "token": "a1"})
                self.assertEqual(first, {"ok": True, "job": "tok", "printer": "west",
                                         "sheet": 1, "token": "a1"})
                # The same token replayed after a lost acknowledgement must not
                # eject a second physical sheet.
                replay = await exchange(west, {
                    "op": "print", "job": "tok", "label": "T", "token": "a1"})
                self.assertEqual(replay, {"ok": False, "error": "duplicate", "token": "a1"})
                # A new token is still a distinct attempt and stays a no-op here
                # because the journal already binds the job to one sheet path;
                # the spool only ever sends a new token after a real restart.
                self.assertEqual(len(paper_rows(bench, "west")), 1)


class SwitchTest(unittest.IsolatedAsyncioTestCase):
    async def test_switch_unavailable_then_ordering_and_single_sheet(self):
        async with dual_bench() as bench:
            west, east = bench.specs["west"][0], bench.specs["east"][0]
            async with client(bench.spool_path) as dispatch, client(west) as west_ctl:
                await west_ctl("fault", job="A", hold="before", drop_ack=False)
                self.assertEqual((await dispatch("submit", job="A", label="LABEL A"))["state"],
                                 "queued")
                await observe(west, "A", "before_output")

                # east is not running: the switch must fail and keep west.
                self.assertEqual(await dispatch("switch", printer="east"),
                                 {"ok": False, "error": "printer_unavailable"})
                await bench.start_printer("east")
                self.assertEqual(await dispatch("switch", printer="east"),
                                 {"ok": True, "printer": "east"})

                # Queued order then new submissions, all on east, in order.
                self.assertEqual((await dispatch("submit", job="B", label="LABEL B"))["state"],
                                 "queued")
                self.assertEqual((await dispatch("submit", job="C", label="LABEL C"))["state"],
                                 "queued")
                await wait_for_request(
                    lambda: dispatch("status", job="C"),
                    lambda reply: reply["state"] == "printed",
                )
                self.assertEqual(jobs_on_paper(bench, "east"), ["A", "B", "C"])
                self.assertEqual((await dispatch("status", job="A"))["receipt"],
                                 {"printer": "east", "sheet": 1})
                self.assertEqual((await dispatch("status", job="B"))["receipt"],
                                 {"printer": "east", "sheet": 2})
                self.assertEqual((await dispatch("status", job="C"))["receipt"],
                                 {"printer": "east", "sheet": 3})

                # Releasing the old gate must not eject a second copy of A.
                self.assertEqual(await west_ctl("release", job="A"), {"ok": True})
                await asyncio.sleep(0.15)
                self.assertEqual(all_paper_jobs(bench).count("A"), 1)
                self.assertEqual(jobs_on_paper(bench, "west"), [])

    async def test_unknown_device_is_bad_request(self):
        async with dual_bench() as bench:
            async with client(bench.spool_path) as dispatch:
                self.assertEqual(await dispatch("switch", printer="north"),
                                 {"ok": False, "error": "bad_request"})

    async def test_switch_keeps_identity_mismatch_unavailable(self):
        # A process answering with a different printer identity on the
        # registered socket is not the registered device.
        async with dual_bench() as bench:
            east_path, east_paper = bench.specs["east"]
            rogue_log = bench.tmp / "rogue.log"
            with open(rogue_log, "wb") as rogue_handle:
                wrong = await asyncio.create_subprocess_exec(
                    "python3", "-B", "printer_fixture.py",
                    "--socket", east_path, "--name", "rogue", "--paper", east_paper,
                    stdout=rogue_handle, stderr=subprocess.STDOUT,
                    cwd=Path(__file__).resolve().parent.parent,
                )
                try:
                    async def rogue_health():
                        if wrong.returncode is not None:
                            raise RuntimeError(
                                f"rogue exited {wrong.returncode}: {rogue_log.read_text()}")
                        try:
                            return await exchange(east_path, {"op": "health"})
                        except OSError:
                            return None

                    await wait_for_request(rogue_health,
                                           lambda reply: reply and reply.get("ok"))
                    async with client(bench.spool_path) as dispatch:
                        self.assertEqual(await dispatch("switch", printer="east"),
                                         {"ok": False, "error": "printer_unavailable"})
                        # West stays the dispatch target.
                        self.assertEqual(
                            (await dispatch("submit", job="keep", label="KEEP"))["state"],
                            "queued",
                        )
                        done = await wait_for_request(
                            lambda: dispatch("status", job="keep"),
                            lambda reply: reply["state"] == "printed",
                        )
                        self.assertEqual(done["receipt"]["printer"], "west")
                finally:
                    wrong.terminate()
                    await wrong.wait()

    async def test_old_order_converges_after_restart_with_one_sheet(self):
        async with dual_bench() as bench:
            west = bench.specs["west"][0]
            async with client(bench.spool_path) as dispatch, client(west) as west_ctl:
                await west_ctl("fault", job="old", hold="before", drop_ack=False)
                await dispatch("submit", job="old", label="OLD LABEL")
                await observe(west, "old", "before_output")
                self.assertEqual(await dispatch("status", job="old"),
                                 {"ok": True, "job": "old", "state": "printing",
                                  "receipt": None})

                # The west process dies holding the job; spool keeps it pending.
                await bench.stop_printer("west")
                await asyncio.sleep(0.2)
                stopped = await dispatch("status", job="old")
                self.assertIn(stopped["state"], ("printing", "uncertain"))
                self.assertIsNone(stopped["receipt"])
                self.assertEqual(read_paper(bench.specs["west"][1]), [])

                # Same name comes back on the same socket and paper.
                await bench.start_printer("west")
                done = await wait_for_request(
                    lambda: dispatch("status", job="old"),
                    lambda reply: reply["state"] == "printed",
                )
                self.assertEqual(done["receipt"], {"printer": "west", "sheet": 1})
                self.assertEqual(jobs_on_paper(bench, "west"), ["old"])
                self.assertEqual(all_paper_jobs(bench).count("old"), 1)

    async def test_in_flight_job_recovers_when_device_restarts_quickly(self):
        # A long ack timeout keeps the print attempt in flight when the device
        # process is killed and restarted inside that window.
        async with dual_bench(ack_timeout="5") as bench:
            west = bench.specs["west"][0]
            async with client(bench.spool_path) as dispatch, client(west) as west_ctl:
                await west_ctl("fault", job="live", hold="before", drop_ack=False)
                await dispatch("submit", job="live", label="LIVE")
                await observe(west, "live", "before_output")
                # Kill and immediately restart while the spool's print call is
                # still waiting (in flight), before its ack deadline.
                await bench.stop_printer("west")
                await bench.start_printer("west")
                done = await wait_for_request(
                    lambda: dispatch("status", job="live"),
                    lambda reply: reply["state"] == "printed",
                )
                self.assertEqual(done["receipt"], {"printer": "west", "sheet": 1})
                self.assertEqual(jobs_on_paper(bench, "west"), ["live"])
                self.assertEqual(all_paper_jobs(bench).count("live"), 1)


class PickupTest(unittest.IsolatedAsyncioTestCase):
    async def test_wrong_sheet_race_and_idempotent_retry(self):
        async with dual_bench() as bench:
            west, east = bench.specs["west"][0], bench.specs["east"][0]
            await bench.start_printer("east")
            async with (client(bench.spool_path) as dispatch,
                        client(west) as west_ctl,
                        client(east) as east_ctl):
                await dispatch("switch", printer="east")
                # East gets sheet 1 for job E.
                await dispatch("submit", job="E", label="EAST LABEL")
                await wait_for_request(lambda: dispatch("status", job="E"),
                                       lambda reply: reply["state"] == "printed")
                await dispatch("switch", printer="west")
                # West prints W, loses the acknowledgement after output.
                await west_ctl("fault", job="W", hold="after", drop_ack=True)
                await dispatch("submit", job="W", label="WEST LABEL")
                await observe(west, "W", "after_output")
                # The acknowledgement is dropped, but the paper journal is the
                # physical truth: the watcher converges the job to printed with
                # the real printer and sheet even though west never answers.
                w_status = await wait_for_request(
                    lambda: dispatch("status", job="W"),
                    lambda reply: reply["state"] == "printed",
                )
                self.assertEqual(w_status["receipt"], {"printer": "west", "sheet": 1})
                # Both physical journals now hold a sheet 1.
                self.assertEqual(paper_rows(bench, "west")[0]["sheet"], 1)
                self.assertEqual(paper_rows(bench, "east")[0]["sheet"], 1)

                # Scanning east's physical sheet for the west job fails.
                self.assertEqual(
                    await dispatch("pickup", job="W", printer="east", sheet=1,
                                   collector="crew-1"),
                    {"ok": False, "error": "wrong_sheet"},
                )
                # Not-ready and unknown jobs.
                await west_ctl("fault", job="later", hold="before", drop_ack=False)
                await dispatch("submit", job="later", label="LATER")
                self.assertEqual(
                    await dispatch("pickup", job="later", printer="west", sheet=9,
                                   collector="crew-1"),
                    {"ok": False, "error": "not_ready"},
                )
                self.assertEqual(
                    await dispatch("pickup", job="ghost", printer="west", sheet=1,
                                   collector="crew-1"),
                    {"ok": False, "error": "unknown_job"},
                )

                # Two connections race for the real sheet; exactly one wins.
                winner_reply = {
                    "ok": True, "job": "W", "printer": "west", "sheet": 1,
                    "collector": "crew-1",
                }
                async with client(bench.spool_path) as first, \
                        client(bench.spool_path) as second:
                    results = await asyncio.gather(
                        first("pickup", job="W", printer="west", sheet=1,
                              collector="crew-1"),
                        second("pickup", job="W", printer="west", sheet=1,
                               collector="crew-2"),
                    )
                self.assertIn(results, [
                    [winner_reply, {"ok": False, "error": "picked_up"}],
                    [{"ok": False, "error": "picked_up"},
                     {"ok": True, "job": "W", "printer": "west", "sheet": 1,
                      "collector": "crew-2"}],
                ])
                winning_collector = next(
                    reply["collector"] for reply in results if reply["ok"]
                )
                # The winner retries with the same physical sheet and gets the
                # original result back.
                retry = await dispatch("pickup", job="W", printer="west", sheet=1,
                                       collector=winning_collector)
                self.assertEqual(retry["collector"], winning_collector)
                self.assertTrue(retry["ok"])

                # Status reflects the actual sheet even while west is silent.
                self.assertEqual((await dispatch("status", job="W"))["receipt"],
                                 {"printer": "west", "sheet": 1})
                self.assertEqual((await dispatch("status", job="W"))["state"], "printed")

                # Releasing the held acknowledgement changes nothing physical.
                await west_ctl("release", job="W")
                await west_ctl("release", job="later")
                await asyncio.sleep(0.2)
                self.assertEqual(all_paper_jobs(bench).count("W"), 1)
                self.assertEqual(jobs_on_paper(bench, "west"), ["W", "later"])

    async def test_pickup_validation(self):
        async with dual_bench() as bench:
            async with client(bench.spool_path) as dispatch:
                for bad in (
                    {"job": "W", "printer": "west", "sheet": 0, "collector": "c"},
                    {"job": "W", "printer": "west", "sheet": "1", "collector": "c"},
                    {"job": "W", "printer": "we$t", "sheet": 1, "collector": "c"},
                    {"job": "W", "printer": "west", "sheet": 1, "collector": "c!"},
                ):
                    self.assertEqual(
                        await dispatch("pickup", **bad),
                        {"ok": False, "error": "bad_request"},
                    )


class PersistentConnectionTest(unittest.IsolatedAsyncioTestCase):
    async def test_same_connection_and_pid_survive_switch(self):
        async with dual_bench() as bench:
            pid_before = bench.daemon.pid
            reader, writer = await asyncio.open_unix_connection(bench.spool_path)
            try:
                async def request(message):
                    writer.write((json.dumps(message) + "\n").encode())
                    await writer.drain()
                    return await receive(reader)

                await bench.start_printer("east")
                self.assertEqual(await request({"op": "switch", "printer": "east"}),
                                 {"ok": True, "printer": "east"})
                self.assertEqual(
                    await request({"op": "submit", "job": "z", "label": "ZED"}),
                    {"ok": True, "job": "z", "state": "queued", "receipt": None},
                )
                done = await wait_for_request(
                    lambda: request({"op": "status", "job": "z"}),
                    lambda reply: reply["state"] == "printed",
                )
                self.assertEqual(done["receipt"], {"printer": "east", "sheet": 1})
            finally:
                await close(writer)
            self.assertEqual(bench.daemon.pid, pid_before)

    async def test_new_work_is_not_blocked_by_old_gate(self):
        async with dual_bench(ack_timeout="5") as bench:
            west = bench.specs["west"][0]
            async with (client(bench.spool_path) as dispatch,
                        client(west) as west_ctl):
                await west_ctl("fault", job="stuck", hold="before", drop_ack=False)
                await dispatch("submit", job="stuck", label="STUCK")
                await observe(west, "stuck", "before_output")
                await bench.start_printer("east")
                await dispatch("switch", printer="east")
                # The west gate stays closed; east keeps taking new jobs now.
                for index in range(3):
                    await dispatch("submit", job=f"flow-{index}", label="FLOW")
                last = await wait_for_request(
                    lambda: dispatch("status", job="flow-2"),
                    lambda reply: reply["state"] == "printed",
                )
                self.assertEqual(last["receipt"], {"printer": "east", "sheet": 4})
                # Stuck was migrated to east as the first east sheet.
                self.assertEqual(jobs_on_paper(bench, "east"),
                                 ["stuck", "flow-0", "flow-1", "flow-2"])
                await west_ctl("release", job="stuck")
                await asyncio.sleep(0.1)
                self.assertEqual(all_paper_jobs(bench).count("stuck"), 1)

    async def test_replay_and_conflict_semantics_unchanged(self):
        async with dual_bench() as bench:
            async with client(bench.spool_path) as dispatch:
                await bench.start_printer("east")
                await dispatch("switch", printer="east")
                await dispatch("submit", job="r", label="REPLAY")
                first = await wait_for_request(
                    lambda: dispatch("status", job="r"),
                    lambda reply: reply["state"] == "printed",
                )
                self.assertEqual(
                    await dispatch("submit", job="r", label="REPLAY"), first,
                )
                self.assertEqual(
                    await dispatch("submit", job="r", label="OTHER"),
                    {"ok": False, "error": "job_conflict"},
                )

    async def test_capacity_limits_apply_dual_mode(self):
        async with dual_bench(ack_timeout="5") as bench:
            west = bench.specs["west"][0]
            async with (client(bench.spool_path) as dispatch,
                        client(west) as west_ctl):
                await west_ctl("fault", job="head", hold="before", drop_ack=False)
                await dispatch("submit", job="head", label="HEAD")
                await observe(west, "head", "before_output")
                for index in range(MAX_ACTIVE - 1):
                    self.assertEqual(
                        (await dispatch("submit", job=f"n{index}", label="X"))["state"],
                        "queued",
                    )
                self.assertEqual(
                    await dispatch("submit", job="overflow", label="X"),
                    {"ok": False, "error": "queue_full"},
                )
                self.assertEqual(await dispatch("health"),
                                 {"ok": True, "active": MAX_ACTIVE})
                await west_ctl("release", job="head")
                await wait_for_request(lambda: dispatch("health"),
                                       lambda reply: reply["active"] == 0)

    async def test_identity_history_is_bounded_to_max_jobs(self):
        async with dual_bench(ack_timeout="5") as bench:
            async with client(bench.spool_path) as dispatch:
                # Fill the whole in-memory identity history one job at a time so
                # the 32-active cap never trips; completed jobs stay retained.
                for index in range(MAX_JOBS):
                    job_id = f"h{index}"
                    self.assertEqual(
                        (await dispatch("submit", job=job_id, label="H"))["state"],
                        "queued",
                    )
                    await wait_for_request(
                        lambda j=job_id: dispatch("status", job=j),
                        lambda reply: reply["state"] == "printed",
                    )
                self.assertEqual(
                    await dispatch("submit", job="onemore", label="H"),
                    {"ok": False, "error": "queue_full"},
                )
                # Retained identities still answer status instead of unknown.
                self.assertEqual(
                    (await dispatch("status", job="h0"))["state"], "printed",
                )
