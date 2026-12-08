import asyncio
import unittest

from demo import bench, client, read_paper, scenario, wait_for_request
from spool import MAX_ACTIVE
from wire import close, receive


class SpoolTest(unittest.IsolatedAsyncioTestCase):
    async def test_lost_ack_has_a_physical_sheet(self):
        await scenario()

    async def test_timeout_before_output_does_not_stop_the_printer(self):
        async with bench(ack_timeout="0.3") as (spool, printer, paper):
            async with client(spool) as dispatch, client(printer) as device:
                await device("fault", job="late", hold="before", drop_ack=False)
                await dispatch("submit", job="late", label="LATE BIN")
                await wait_for_request(lambda: device("observe", job="late"),
                                       lambda reply: reply["phase"] == "before_output")
                timed_out = await wait_for_request(lambda: dispatch("status", job="late"),
                                                   lambda reply: reply["state"] == "uncertain")
                self.assertIsNone(timed_out["receipt"])
                self.assertEqual(read_paper(paper), [])
                await device("release", job="late")
                await wait_for_request(lambda: device("observe", job="late"),
                                       lambda reply: reply["phase"] == "ack_ready")
                self.assertEqual([row["job"] for row in read_paper(paper)], ["late"])
                self.assertEqual(await dispatch("status", job="late"), timed_out)

    async def test_identity_order_and_rejected_jobs(self):
        async with bench() as (spool, printer, paper), client(spool) as first, client(spool) as other:
            async with client(printer) as device:
                self.assertEqual(await device("fault", job="a", hold="before", drop_ack=False), {"ok": True})
                a = await first("submit", job="a", label="SORT / 北")
                self.assertEqual(a["state"], "queued")
                await wait_for_request(lambda: device("observe", job="a"),
                                       lambda reply: reply["phase"] == "before_output")
                b = await other("submit", job="b", label="SORT / SOUTH")
                self.assertEqual(b["state"], "queued")
                self.assertEqual(read_paper(paper), [])
                replay = await other("submit", job="a", label="SORT / 北")
                self.assertEqual(replay["state"], "printing")
                self.assertEqual(await other("submit", job="a", label="WRONG"),
                                 {"ok": False, "error": "job_conflict"})
                self.assertEqual(await first("submit", job="c", label="bad\nlabel"),
                                 {"ok": False, "error": "bad_request"})
                self.assertEqual(await first("status", job="c"), {"ok": False, "error": "unknown_job"})
                await device("release", job="a")

            done = await wait_for_request(lambda: first("status", job="b"),
                                          lambda reply: reply["state"] == "printed")
            self.assertEqual(done["receipt"], {"printer": "west", "sheet": 2})
            self.assertEqual((await other("status", job="a"))["receipt"], {"printer": "west", "sheet": 1})
            self.assertEqual([(row["job"], row["label"]) for row in read_paper(paper)],
                             [("a", "SORT / 北"), ("b", "SORT / SOUTH")])

    async def test_active_capacity_and_replay_at_capacity(self):
        async with bench(ack_timeout="8") as (spool, printer, paper):
            async with client(spool) as dispatch, client(printer) as device:
                await device("fault", job="first", hold="before", drop_ack=False)
                await dispatch("submit", job="first", label="FIRST")
                await wait_for_request(lambda: device("observe", job="first"),
                                       lambda reply: reply["phase"] == "before_output")
                for index in range(1, MAX_ACTIVE):
                    result = await dispatch("submit", job=f"item-{index}", label="BIN LABEL")
                    self.assertEqual(result["state"], "queued")
                self.assertEqual(await dispatch("submit", job="overflow", label="WAIT"),
                                 {"ok": False, "error": "queue_full"})
                self.assertEqual((await dispatch("submit", job="first", label="FIRST"))["state"], "printing")
                await device("release", job="first")
                await wait_for_request(lambda: dispatch("health"), lambda reply: reply["active"] == 0)
                after = await dispatch("submit", job="overflow", label="WAIT")
                self.assertEqual(after["state"], "queued")
                await wait_for_request(lambda: dispatch("status", job="overflow"),
                                       lambda reply: reply["state"] == "printed")
                self.assertEqual(len(read_paper(paper)), MAX_ACTIVE + 1)

    async def test_bad_frame_closes_only_the_bad_connection(self):
        async with bench() as (spool, _, paper):
            reader, writer = await asyncio.open_unix_connection(spool)
            try:
                writer.write(b"[1,2,3]\n")
                await writer.drain()
                self.assertEqual(await receive(reader), {"ok": False, "error": "bad_frame"})
                self.assertIsNone(await receive(reader))
            finally:
                await close(writer)
            async with client(spool) as dispatch:
                self.assertEqual(await dispatch("health"), {"ok": True, "active": 0})
            self.assertEqual(read_paper(paper), [])
