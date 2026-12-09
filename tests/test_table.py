import asyncio
import json
import unittest

from demo import client, dual_bench, read_paper
from spool import MAX_ACTIVE, Spool
from wire import exchange

def paper_rows(bench, name):
    path = bench.specs[name][1]
    return read_paper(path) if path.exists() else []


async def table_state(bench):
    return await exchange(bench.table_socket, {"op": "state"})


async def wait_table(bench, predicate, seconds=8, detail="table state"):
    async with asyncio.timeout(seconds):
        while True:
            state = await table_state(bench)
            if predicate(state):
                return state
            await asyncio.sleep(0.02)
    raise AssertionError(f"timed out waiting for {detail}")


async def wait_status(dispatch, job_id, state, seconds=8):
    async with asyncio.timeout(seconds):
        while True:
            reply = await dispatch("status", job=job_id)
            if reply.get("state") == state:
                return reply
            await asyncio.sleep(0.02)


class TableUnitTest(unittest.IsolatedAsyncioTestCase):
    def _spool(self, table="/tmp/table.sock"):
        devices = [
            {"printer": "west", "socket": "/tmp/w.sock", "paper": "/tmp/w.ndjson"},
            {"printer": "east", "socket": "/tmp/e.sock", "paper": "/tmp/e.ndjson"},
        ]
        return Spool("/tmp/w.sock", 1.0, devices, table_socket=table)

    def test_without_table_the_entrances_are_absent(self):
        spool = self._spool(table=None)
        async def run():
            self.assertEqual(
                await spool.request({"op": "table_submit", "job": "a",
                                     "label": "A", "printer": "west"}),
                {"ok": False, "error": "bad_request"})
            self.assertEqual(
                await spool.request({"op": "table_take", "job": "a",
                                     "printer": "west", "sheet": 1,
                                     "collector": "c"}),
                {"ok": False, "error": "bad_request"})
        self._run(run)

    def _run(self, coro_fn):
        asyncio.run(coro_fn())

    def test_table_submit_validation_and_conflicts(self):
        spool = self._spool()
        cases = [
            ({"op": "table_submit", "job": "a", "label": "A"}, "bad_request"),
            ({"op": "table_submit", "job": "a", "label": "A",
              "printer": "north"}, "bad_request"),
            ({"op": "table_submit", "job": "bad id", "label": "A",
              "printer": "west"}, "bad_request"),
            ({"op": "table_submit", "job": "a", "label": "bad\nlabel",
              "printer": "west"}, "bad_request"),
            ({"op": "table_submit", "job": "a", "label": "A",
              "printer": "west", "x": 1}, "bad_request"),
        ]
        for message, code in cases:
            self.assertEqual(spool.table_submit(message),
                             {"ok": False, "error": code}, message)
        ok = spool.table_submit({"op": "table_submit", "job": "a",
                                 "label": "A", "printer": "west"})
        self.assertEqual(ok, {"ok": True, "job": "a", "state": "queued",
                              "receipt": None})
        # Same identity/content/machine retried returns the same state.
        self.assertEqual(spool.table_submit({"op": "table_submit", "job": "a",
                                             "label": "A", "printer": "west"}), ok)
        # Same identity with changed content or machine conflicts.
        self.assertEqual(spool.table_submit({"op": "table_submit", "job": "a",
                                             "label": "OTHER", "printer": "west"}),
                         {"ok": False, "error": "job_conflict"})
        self.assertEqual(spool.table_submit({"op": "table_submit", "job": "a",
                                             "label": "A", "printer": "east"}),
                         {"ok": False, "error": "job_conflict"})
        # The ordinary submit entrance never re-admits or replays a shared
        # identity; a different identity is still admitted normally.
        async def submit_shared():
            self.assertEqual(
                await spool.request({"op": "submit", "job": "a", "label": "A"}),
                {"ok": False, "error": "job_conflict"})
        self._run(submit_shared)

    def test_capacity_accounting(self):
        spool = self._spool()
        for index in range(MAX_ACTIVE):
            self.assertEqual(
                spool.table_submit({"op": "table_submit", "job": f"s{index}",
                                    "label": "L", "printer": "west"})["ok"], True)
        self.assertEqual(
            spool.table_submit({"op": "table_submit", "job": "over",
                                "label": "L", "printer": "west"}),
            {"ok": False, "error": "queue_full"})
        # Once a shared sheet is physically accounted the slot is returned.
        spool._observe_shared_placement(
            spool.jobs["s0"], {"printer": "west", "sheet": 1, "job": "s0",
                               "label": "L"})
        self.assertEqual(spool.active, MAX_ACTIVE - 1)
        self.assertEqual(
            spool.table_submit({"op": "table_submit", "job": "over2",
                                "label": "L", "printer": "west"})["state"],
            "queued")


class TableFixtureTest(unittest.IsolatedAsyncioTestCase):
    async def test_one_slot_two_machines_and_take_race(self):
        async with dual_bench(ack_timeout="0.6", table=True,
                              start=("west", "east")) as bench:
            async with client(bench.spool_path) as dispatch:
                a = await dispatch("table_submit", job="A", label="SHARED A",
                                   printer="west")
                b = await dispatch("table_submit", job="B", label="SHARED B",
                                   printer="east")
                self.assertEqual((a["state"], b["state"]), ("queued", "queued"))
                state = await wait_table(
                    bench, lambda s: s["item"] is not None)
                first = state["item"]["job"]
                self.assertIn(first, ("A", "B"))
                # Only one sheet may be on the table at a time.
                await wait_status(dispatch, first, "printed")
                self.assertEqual(
                    [row["job"] for row in paper_rows(bench, state["item"]["printer"])],
                    [first])

                # The first correct scan wins.
                other = "B" if first == "A" else "A"
                winner = await dispatch("table_take", job=first,
                                        printer=state["item"]["printer"],
                                        sheet=state["item"]["sheet"],
                                        collector="c1")
                self.assertTrue(winner["ok"])
                self.assertEqual(await dispatch("table_take", job=first,
                                                printer=state["item"]["printer"],
                                                sheet=state["item"]["sheet"],
                                                collector="c2"),
                                 {"ok": False, "error": "picked_up"})
                # The freed slot admits the other machine's sheet.
                state = await wait_table(
                    bench, lambda s: s["item"] is not None
                    and s["item"]["job"] == other,
                    detail="the other machine to enter the freed table")
                self.assertEqual(state["taken"], 1)
                # Retrying the winner after the table moved on echoes the
                # original receipt.
                self.assertEqual(await dispatch("table_take", job=first,
                                                printer=winner["printer"],
                                                sheet=winner["sheet"],
                                                collector="c1"), winner)

                await wait_status(dispatch, other, "printed")
                taken = await dispatch("table_take", job=other,
                                       printer=state["item"]["printer"],
                                       sheet=state["item"]["sheet"],
                                       collector="c3")
                self.assertTrue(taken["ok"])
                final = await wait_table(
                    bench, lambda s: s["item"] is None and s["taken"] == 2)
                self.assertEqual(final["taken"], 2)
                self.assertEqual(
                    len(paper_rows(bench, "west")) + len(paper_rows(bench, "east")),
                    2)

    async def test_unknown_and_not_ready_take_codes(self):
        async with dual_bench(ack_timeout="0.6", table=True,
                              start=("west", "east")) as bench:
            async with client(bench.spool_path) as dispatch:
                self.assertEqual(
                    await dispatch("table_take", job="ghost", printer="west",
                                   sheet=1, collector="c"),
                    {"ok": False, "error": "unknown_job"})
                await dispatch("table_submit", job="A", label="A", printer="west")
                self.assertEqual(
                    await dispatch("table_take", job="A", printer="west",
                                   sheet=1, collector="c"),
                    {"ok": False, "error": "not_ready"})
                self.assertEqual(
                    await dispatch("table_take", job="A", printer="west",
                                   sheet=1, collector="c", x=1),
                    {"ok": False, "error": "bad_request"})

    async def test_held_gate_machine_never_occupies_free_table(self):
        async with dual_bench(ack_timeout="0.6", table=True,
                              start=("west", "east")) as bench:
            west = bench.specs["west"][0]
            async with client(bench.spool_path) as dispatch, client(west) as ctl:
                # A's earlier shared placement is stopped before output.
                await ctl("fault", job="A", hold="before", drop_ack=False)
                await dispatch("table_submit", job="A", label="A", printer="west")
                # Let west reach the gate before B is submitted.
                async with asyncio.timeout(5):
                    while True:
                        if (await exchange(west, {"op": "observe", "job": "A"})
                                ).get("phase") == "before_output":
                            break
                        await asyncio.sleep(0.02)
                await dispatch("table_submit", job="B", label="B", printer="east")
                state = await wait_table(
                    bench, lambda s: s["item"] is not None,
                    detail="B to take the free table")
                self.assertEqual(state["item"]["job"], "B")
                self.assertEqual(state["item"]["printer"], "east")
                await dispatch("table_take", job="B", printer="east", sheet=1,
                               collector="c")
                await ctl("release", job="A")
                state = await wait_table(
                    bench, lambda s: s["item"] is not None
                    and s["item"]["job"] == "A",
                    detail="A to enter the now-free table")


if __name__ == "__main__":
    unittest.main()
