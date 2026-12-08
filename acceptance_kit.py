"""End-to-end acceptance walkthrough for tearable kit labels.

Uses two real printer fixture processes and one persistent dispatch
connection, exactly like the bench brief:

* a three-sheet kit on west is held before its second sheet;
* neither a single member nor an assumed-complete kit can be collected;
* a normal job and then a rush job are queued while west stays blocked, and
  the rush physically comes out of the other (east) printer;
* west is killed and restarted on its original paper journal, and the kit
  finishes as one contiguous range keeping its earlier prefix;
* both journals, the normal job and the final receipt are reconciled;
* wrong and correct pickup ranges are exercised, and spoiled sheets and
  individual members are proven undeliverable.
A second kit exercises the switch path that voids the partial prefix as a
``spoiled`` range and reprints the whole kit on the other machine.
"""

import asyncio
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from demo import client, dual_bench  # noqa: E402
from wire import exchange  # noqa: E402


def check(cond, detail):
    if not cond:
        raise AssertionError(detail)
    print(f"  ok: {detail}")


def paper(bench, name):
    path = bench.specs[name][1]
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines()]


def jobs_on(bench, name):
    return [row["job"] for row in paper(bench, name)]


async def observe(device_path, job, phase, seconds=15):
    async with asyncio.timeout(seconds):
        while True:
            reply = await exchange(device_path, {"op": "observe", "job": job})
            if reply.get("phase") == phase:
                return
            await asyncio.sleep(0.02)


async def wait_kit(dispatch, kit_id, state="printed", seconds=15):
    async with asyncio.timeout(seconds):
        while True:
            reply = await dispatch("kit_status", kit=kit_id)
            if reply.get("state") == state:
                return reply
            await asyncio.sleep(0.02)


async def wait_status(dispatch, job_id, state, seconds=15):
    async with asyncio.timeout(seconds):
        while True:
            reply = await dispatch("status", job=job_id)
            if reply.get("state") == state:
                return reply
            await asyncio.sleep(0.02)


async def wait_east_online(dispatch, seconds=15):
    # Wait until the spool's supervisor has marked east online. This is a
    # read-only probe: a switch must not be used because it would migrate the
    # pending kit off west and back, forcing an unwanted reprint.
    async with asyncio.timeout(seconds):
        while True:
            reply = await dispatch("printers")
            states = {entry["printer"]: entry["online"]
                      for entry in reply["printers"]}
            if states.get("east"):
                return
            await asyncio.sleep(0.02)


def kit_request(kit_id, *pairs):
    return ("kit_submit",
            {"kit": kit_id,
             "parts": [{"job": job, "label": text} for job, text in pairs]})


async def main():
    async with dual_bench(ack_timeout="0.6") as bench:
        west, east = bench.specs["west"][0], bench.specs["east"][0]
        spool = bench.spool_path
        pid_before = bench.daemon.pid

        async with client(spool) as dispatch, client(west) as west_ctl:
            print("1) A three-sheet kit on west is held before its second sheet")
            await west_ctl("fault", job="face-2", hold="before", drop_ack=False)
            op, fields = kit_request(
                "KIT-1", ("face-1", "FACE LABEL"),
                ("face-2", "BOX LABEL"), ("face-3", "STUB LABEL"))
            admitted = await dispatch(op, **fields)
            check(admitted == {"ok": True, "kit": "KIT-1", "state": "pending",
                               "receipt": None, "spoiled": []},
                  "kit_submit admits the ordered three-part kit as pending")
            await observe(west, "face-2", "before_output")
            check(jobs_on(bench, "west") == ["face-1"],
                  "the first sheet already sits in west's journal")
            check((await dispatch("kit_status", kit="KIT-1"))["state"] == "pending",
                  "the kit stays pending while incomplete")

            print("2) Neither a loose sheet nor an assumed kit can be collected")
            check(await dispatch("pickup", job="face-1", printer="west",
                                 sheet=1, collector="crew-1")
                  == {"ok": False, "error": "kit_only"},
                  "the old pickup entrance refuses a kit member (kit_only)")
            check(await dispatch("kit_pickup", kit="KIT-1", printer="west",
                                 first=1, count=3, collector="crew-1")
                  == {"ok": False, "error": "not_ready"},
                  "collecting an assumed-complete kit returns not_ready")

            print("3) Queue a normal job, then a rush, while west stays blocked")
            # Bring east up and wait for the spool to discover it, without
            # switching: a switch would migrate and reprint the pending kit.
            await bench.start_printer("east")
            await wait_east_online(dispatch)

            normal = await dispatch("submit", job="plain-1", label="PLAIN JOB")
            check(normal["state"] == "queued", "the normal job is queued behind the kit")
            check((await dispatch("status", job="plain-1"))["state"] == "queued",
                  "the normal job stays queued while west's kit gate is held")

            rush = await dispatch("submit", job="rush-1", label="RUSH JOB",
                                  priority="rush")
            check(rush["state"] == "queued", "the rush is accepted")
            rush_done = await wait_status(dispatch, "rush-1", "printed")
            check(rush_done["receipt"]["printer"] == "east",
                  "the rush physically prints on east, not behind west's gate")
            check(jobs_on(bench, "east") == ["rush-1"],
                  "east's journal holds only the rush")
            check(jobs_on(bench, "west") == ["face-1"],
                  "west still holds just the first kit sheet while blocked")

            print("4) Kill west and restart it on the original paper journal")
            await bench.stop_printer("west")
            await asyncio.sleep(0.15)
            await bench.start_printer("west")
            completed = await wait_kit(dispatch, "KIT-1")
            check(completed["receipt"] == {"printer": "west", "first": 1,
                                           "count": 3},
                  "the kept prefix completes into one contiguous 1..3 range")
            check(completed["spoiled"] == [],
                  "a same-journal restart produces no spoiled range")
            kit_rows = paper(bench, "west")[:3]
            check([row["job"] for row in kit_rows]
                  == ["face-1", "face-2", "face-3"],
                  "the first three west sheets are the kit members in order")
            check([row["sheet"] for row in kit_rows] == [1, 2, 3],
                  "the kit sheets are contiguous sheet numbers")
            check([(row["job"], row["label"]) for row in kit_rows]
                  == [("face-1", "FACE LABEL"), ("face-2", "BOX LABEL"),
                      ("face-3", "STUB LABEL")],
                  "the journal still identifies every sheet by original job/label")

            print("5) The queued normal job then completes on west")
            plain_done = await wait_status(dispatch, "plain-1", "printed")
            check(plain_done["receipt"] == {"printer": "west", "sheet": 4},
                  "the normal job prints after the kit at the next west sheet")
            check(jobs_on(bench, "west")
                  == ["face-1", "face-2", "face-3", "plain-1"],
                  "west order is the full kit followed by the normal job")

            print("6) Wrong pickup ranges fail; the correct range wins once")
            check(await dispatch("kit_pickup", kit="KIT-1", printer="east",
                                 first=1, count=3, collector="crew-1")
                  == {"ok": False, "error": "wrong_sheet"},
                  "scanning east for the west kit is wrong_sheet")
            check(await dispatch("kit_pickup", kit="KIT-1", printer="west",
                                 first=2, count=3, collector="crew-1")
                  == {"ok": False, "error": "wrong_sheet"},
                  "a wrong first sheet is wrong_sheet")
            check(await dispatch("kit_pickup", kit="KIT-1", printer="west",
                                 first=1, count=2, collector="crew-1")
                  == {"ok": False, "error": "wrong_sheet"},
                  "a wrong count is wrong_sheet")
            win = {"ok": True, "kit": "KIT-1", "printer": "west",
                   "first": 1, "count": 3, "collector": "crew-1"}
            check(await dispatch("kit_pickup", kit="KIT-1", printer="west",
                                 first=1, count=3, collector="crew-1") == win,
                  "the correct range is handed to the collector")
            check(await dispatch("kit_pickup", kit="KIT-1", printer="west",
                                 first=1, count=3, collector="crew-1") == win,
                  "the winner's exact retry returns the same receipt")
            check(await dispatch("kit_pickup", kit="KIT-1", printer="west",
                                 first=1, count=3, collector="crew-2")
                  == {"ok": False, "error": "picked_up"},
                  "another collector scanning the same kit gets picked_up")
            check(await dispatch("pickup", job="face-2", printer="west",
                                 sheet=2, collector="crew-2")
                  == {"ok": False, "error": "kit_only"},
                  "an individual member still cannot be collected loose")

            print("7) A second kit: switching voids the partial prefix as spoiled")
            async with client(west) as west_ctl2:
                await west_ctl2("fault", job="box-2", hold="before",
                                drop_ack=False)
                op, fields = kit_request(
                    "KIT-2", ("box-1", "B1"), ("box-2", "B2"), ("box-3", "B3"))
                await dispatch(op, **fields)
                await observe(west, "box-2", "before_output")
                check(jobs_on(bench, "west")[-1:] == ["box-1"],
                      "the second kit's first sheet is on west before switching")
                check(await dispatch("switch", printer="east")
                      == {"ok": True, "printer": "east"},
                      "switch moves the pending kit without splitting it")
                done2 = await wait_kit(dispatch, "KIT-2")
                # East already holds the rush at sheet 1, so the reprinted kit
                # occupies the next contiguous three sheets.
                east_before = next(row["sheet"] for row in paper(bench, "east")
                                   if row["job"] == "rush-1")
                expected_first = east_before + 1
                check(done2["receipt"] == {"printer": "east",
                                           "first": expected_first, "count": 3},
                      "the full second kit reprints contiguously on east")
                check(done2["spoiled"] == [{"printer": "west", "first": 5,
                                            "count": 1}],
                      "the one-sheet west prefix is reported as spoiled")
                check(jobs_on(bench, "east") == ["rush-1", "box-1", "box-2",
                                                 "box-3"],
                      "east keeps the rush then the complete reprinted kit")
                # The physical world has only the spoiled prefix and final kit.
                west_rows = paper(bench, "west")
                check(west_rows[-1]["job"] == "box-1" and west_rows[-1]["sheet"] == 5,
                      "the spoiled west prefix exists physically but is voided")
                check(await dispatch("kit_pickup", kit="KIT-2", printer="west",
                                     first=5, count=1, collector="crew-1")
                      == {"ok": False, "error": "wrong_sheet"},
                      "the spoiled prefix range cannot be collected")
                check(await dispatch("pickup", job="box-1", printer="west",
                                     sheet=5, collector="crew-1")
                      == {"ok": False, "error": "kit_only"},
                      "the spoiled member sheet cannot be collected loose")
                win2 = await dispatch("kit_pickup",
                                      kit="KIT-2", printer="east",
                                      first=expected_first, count=3,
                                      collector="crew-3")
                check(win2 == {"ok": True, "kit": "KIT-2", "printer": "east",
                               "first": expected_first, "count": 3,
                               "collector": "crew-3"},
                      "the final east kit is collected with the correct range")

            print("8) Final reconciliation of both journals and one connection")
            check(bench.daemon.pid == pid_before,
                  "the service PID is unchanged through the whole walkthrough")
            check(len(paper(bench, "west")) == 5, "west journal has five sheets")
            check(len(paper(bench, "east")) == 4, "east journal has four sheets")
            check(await dispatch("kit_status", kit="missing")
                  == {"ok": False, "error": "unknown_kit"},
                  "an unknown kit is unknown_kit on the same connection")

    print("\nALL KIT ACCEPTANCE CHECKS PASSED")


if __name__ == "__main__":
    asyncio.run(main())
