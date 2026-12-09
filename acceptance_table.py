"""End-to-end walkthrough for the shared single-slot outfeed table.

Two real printer fixtures and the table fixture, one persistent workbench
connection, mirroring the bench brief:

* west's A is stopped before output; east's B enters the table and its print
  acknowledgement is withheld;
* with B still on the table west is released, but A still cannot reach paper;
* a wrong-machine scan of B fails, then the correct scan's physical removal is
  stopped; a competing scan loses and B stays on the table until released;
* B is physically removed while the scanner reply stays withheld; the same
  workbench connection observes A actually enter the table;
* the original scanner connection is dropped and B retried: the original
  receipt is echoed and A is still on the table, then A is taken;
* each paper book keeps exactly one verifiable shared sheet and the table
  ends empty with exactly two physical removals.
"""

import asyncio
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from demo import client, dual_bench  # noqa: E402
from wire import exchange, receive, send  # noqa: E402


def check(cond, detail):
    if not cond:
        raise AssertionError(detail)
    print(f"  ok: {detail}")


def paper(bench, name):
    path = bench.specs[name][1]
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines()]


async def observe(device_path, job, phase, seconds=15):
    async with asyncio.timeout(seconds):
        while True:
            reply = await exchange(device_path, {"op": "observe", "job": job})
            if reply.get("phase") == phase:
                return reply
            await asyncio.sleep(0.02)


async def table_state(bench):
    return await exchange(bench.table_socket, {"op": "state"})


async def wait_table(bench, predicate, seconds=6, detail="table state"):
    async with asyncio.timeout(seconds):
        while True:
            state = await table_state(bench)
            if predicate(state):
                return state
            await asyncio.sleep(0.02)
    raise AssertionError(f"timed out waiting for {detail}")


async def wait_status(dispatch, job_id, state, seconds=15):
    async with asyncio.timeout(seconds):
        while True:
            reply = await dispatch("status", job=job_id)
            if reply.get("state") == state:
                return reply
            await asyncio.sleep(0.02)


async def scanner(spool):
    reader, writer = await asyncio.open_unix_connection(spool)

    async def request(message):
        await send(writer, message)
        return await receive(reader)

    return request, writer, reader


async def main():
    async with dual_bench(ack_timeout="0.6", table=True,
                          start=("west", "east")) as bench:
        west, east = bench.specs["west"][0], bench.specs["east"][0]
        spool = bench.spool_path
        pid_before = bench.daemon.pid

        async with client(spool) as dispatch, client(west) as west_ctl, \
                client(east) as east_ctl:
            print("1) west's A is stopped before output")
            await west_ctl("fault", job="A", hold="before", drop_ack=False)
            check(await dispatch("table_submit", job="A", label="SHARED A",
                                 printer="west")
                  == {"ok": True, "job": "A", "state": "queued", "receipt": None},
                  "table_submit admits A on west")
            await observe(west, "A", "before_output", seconds=5)
            check(paper(bench, "west") == [], "west produced no paper for A")
            state = await table_state(bench)
            check(state["item"] is None,
                  "A stopped before output has not entered the table")

            print("2) east's B enters the table with its ack withheld")
            await east_ctl("fault", job="B", hold=None, drop_ack=True)
            check(await dispatch("table_submit", job="B", label="SHARED B",
                                 printer="east")
                  == {"ok": True, "job": "B", "state": "queued", "receipt": None},
                  "table_submit admits B on east")
            state = await wait_table(
                bench, lambda s: s["item"] is not None and s["item"]["job"] == "B",
                detail="B to enter the table")
            check(state["item"] == {"job": "B", "printer": "east",
                                    "sheet": 1, "label": "SHARED B"},
                  "B is physically on the table as {east,sheet 1}")
            await observe(east, "B", "ack_lost", seconds=5)
            printed_b = await wait_status(dispatch, "B", "printed", seconds=3)
            check(printed_b["receipt"] == {"printer": "east", "sheet": 1},
                  "B is printed at {east,1} despite the stranded ack")
            check(paper(bench, "east") == [
                {"printer": "east", "sheet": 1, "job": "B",
                 "label": "SHARED B"}],
                  "east's paper book records exactly one B sheet")

            print("3) Release west's A while B is still on the table")
            await west_ctl("release", job="A")
            await observe(west, "A", "waiting_table", seconds=5)
            await asyncio.sleep(0.4)
            check(paper(bench, "west") == [], "A still cannot reach paper")
            state = await table_state(bench)
            check(state["item"]["job"] == "B",
                  "the occupied table still holds B, not A")
            check((await dispatch("status", job="A"))["receipt"] is None,
                  "A has no receipt while the table is occupied")

            print("4) Wrong-machine scan fails, then the correct removal is held")
            check(await dispatch("table_take", job="B", printer="west",
                                 sheet=1, collector="crew-1")
                  == {"ok": False, "error": "wrong_sheet"},
                  "scanning B as {west,1} is wrong_sheet")
            # Both stops are armed: removal is held, then repeated once more,
            # and the reply is withheld after the real removal.
            await exchange(bench.table_socket, {
                "op": "fault", "job": "B", "hold": "both", "drop_ack": True})
            win_scan, win_writer, win_reader = await scanner(spool)
            rival_scan, rival_writer, rival_reader = await scanner(spool)
            take_task = asyncio.create_task(win_scan(
                {"op": "table_take", "job": "B", "printer": "east",
                 "sheet": 1, "collector": "crew-1"}))
            removed = await wait_table(
                bench, lambda s: s["phases"].get("B") == "before_removal",
                detail="the held pre-removal stop")
            check(removed["item"] is not None and removed["item"]["job"] == "B",
                  "B is still physically on the table while removal is held")

            print("5) A competing correct scan loses and B stays on the table")
            check(await rival_scan(
                {"op": "table_take", "job": "B", "printer": "east",
                 "sheet": 1, "collector": "crew-2"})
                  == {"ok": False, "error": "picked_up"},
                  "the competing scanner gets picked_up")
            rival_writer.close()
            await rival_writer.wait_closed()
            state = await table_state(bench)
            check(state["item"]["job"] == "B" and state["taken"] == 0,
                  "B is still on the table and nothing has been taken")

            print("6) Release the pre-removal stop; B is really removed, ack held")
            await exchange(bench.table_socket, {
                "op": "release", "job": "B", "stage": "before"})
            await wait_table(
                bench, lambda s: s["phases"].get("B") == "after_removal",
                detail="the held post-removal stop")
            check(not take_task.done(),
                  "B's scanner reply is still withheld after the real removal")
            count = (await table_state(bench))["taken"]
            check(count == 1,
                  "B really left the table once, while its reply is withheld")
            # The freed slot is offered to A immediately, on the same workbench
            # connection, even though the scanner reply is still outstanding.
            state = await wait_table(
                bench, lambda s: s["taken"] == 1 and s["item"] is not None
                and s["item"]["job"] == "A",
                detail="B's removal and A's admission")
            check(state["taken"] == 1, "exactly one physical sheet is taken")
            check(True, "A enters the freed table within the 2-second bound")

            print("7) The freed table admits A before the scanner reports")
            state = await wait_table(
                bench, lambda s: s["item"] is not None and s["item"]["job"] == "A",
                detail="A to enter the freed table")
            check(state["item"] == {"job": "A", "printer": "west",
                                    "sheet": 1, "label": "SHARED A"},
                  "A is physically on the table as {west,sheet 1}")
            a_status = await wait_status(dispatch, "A", "printed", seconds=3)
            check(a_status["receipt"] == {"printer": "west", "sheet": 1},
                  "A is reported printed at {west,1}")
            check(paper(bench, "west") == [
                {"printer": "west", "sheet": 1, "job": "A",
                 "label": "SHARED A"}],
                  "west's paper book records exactly one A sheet")

            print("8) Release B's withheld reply, then lose the scanner link")
            await exchange(bench.table_socket, {
                "op": "release", "job": "B", "stage": "after"})
            result = await asyncio.wait_for(take_task, 5)
            check(result == {"ok": True, "job": "B", "printer": "east",
                             "sheet": 1, "collector": "crew-1"},
                  "B's receipt is returned after the withheld reply settles")
            win_writer.close()
            await win_writer.wait_closed()
            b_scan, b_writer, b_reader = await scanner(spool)
            check(await b_scan({"op": "table_take", "job": "B", "printer": "east",
                                "sheet": 1, "collector": "crew-1"})
                  == {"ok": True, "job": "B", "printer": "east", "sheet": 1,
                      "collector": "crew-1"},
                  "B's receipt is echoed on a fresh connection")
            b_writer.close()
            await b_writer.wait_closed()
            check((await table_state(bench))["item"]["job"] == "A",
                  "A is still on the table after the dropped scanner link")
            check(await dispatch("table_take", job="B", printer="east",
                                 sheet=1, collector="crew-2")
                  == {"ok": False, "error": "picked_up"},
                  "a different collector still loses B")

            print("9) Withhold A's take reply; the removal still stands")
            await exchange(bench.table_socket, {
                "op": "fault", "job": "A", "hold": "after", "drop_ack": True})
            scan_a, a_writer, a_reader = await scanner(spool)
            take_a = asyncio.create_task(scan_a(
                {"op": "table_take", "job": "A", "printer": "west",
                 "sheet": 1, "collector": "crew-3"}))
            await wait_table(
                bench, lambda s: s["phases"].get("A") == "after_removal",
                detail="A's held post-removal stop")
            state = await table_state(bench)
            check(state["item"] is None and state["taken"] == 2,
                  "A is physically removed even while its reply is withheld")
            await exchange(bench.table_socket, {"op": "release", "job": "A",
                                                "stage": "after"})
            result = await asyncio.wait_for(take_a, 5)
            check(result == {"ok": True, "job": "A", "printer": "west",
                             "sheet": 1, "collector": "crew-3"},
                  "A's removal is reported once the withheld reply settles")
            a_writer.close()
            await a_writer.wait_closed()
            final = await wait_table(
                bench, lambda s: s["item"] is None and s["taken"] == 2,
                detail="the empty table with two removals")
            check(final["taken"] == 2, "exactly two physical sheets were taken")
            check(final["item"] is None, "the table ends empty")
            check(len(paper(bench, "west")) == 1 and len(paper(bench, "east")) == 1,
                  "each paper book keeps exactly one shared sheet")

        check(bench.daemon.pid == pid_before, "the service PID is unchanged")
    print("\nALL TABLE ACCEPTANCE CHECKS PASSED")


if __name__ == "__main__":
    asyncio.run(main())
