"""End-to-end acceptance walkthrough matching the dispatch bench brief."""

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


async def observe(device_path, job, phase):
    for _ in range(300):
        reply = await exchange(device_path, {"op": "observe", "job": job})
        if reply.get("phase") == phase:
            return
        await asyncio.sleep(0.02)
    raise AssertionError(f"job {job} never reached phase {phase}")


async def wait_printed(dispatch, job, seconds=6):
    async with asyncio.timeout(seconds):
        while True:
            reply = await dispatch("status", job=job)
            if reply["state"] == "printed":
                return reply
            await asyncio.sleep(0.02)


def paper(bench, name):
    path = bench.specs[name][1]
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines()]


def all_jobs(bench):
    return [r["job"] for r in paper(bench, "west")] + \
           [r["job"] for r in paper(bench, "east")]


async def main():
    async with dual_bench(ack_timeout="0.6") as bench:
        west, east = bench.specs["west"][0], bench.specs["east"][0]
        spool = bench.spool_path
        pid_before = bench.daemon.pid

        async with client(spool) as dispatch, client(west) as west_ctl:
            print("1) A stuck before output on west; switch to unreachable east fails")
            await west_ctl("fault", job="A", hold="before", drop_ack=False)
            await dispatch("submit", job="A", label="LABEL A")
            await observe(west, "A", "before_output")
            check(await dispatch("switch", printer="east")
                  == {"ok": False, "error": "printer_unavailable"},
                  "switch to down east is printer_unavailable")

            print("2) Start east, retry switch succeeds on the same connection")
            await bench.start_printer("east")
            check(await dispatch("switch", printer="east")
                  == {"ok": True, "printer": "east"}, "switch to east succeeds")
            check(bench.daemon.pid == pid_before, "service PID is unchanged")

            print("3) Queued and new jobs print on east in submission order")
            await dispatch("submit", job="B", label="LABEL B")
            await dispatch("submit", job="C", label="LABEL C")
            for job, sheet in (("A", 1), ("B", 2), ("C", 3)):
                reply = await wait_printed(dispatch, job)
                check(reply["receipt"] == {"printer": "east", "sheet": sheet},
                      f"{job} printed on east sheet {sheet}")
            check([r["job"] for r in paper(bench, "east")] == ["A", "B", "C"],
                  "east paper order is A,B,C")

            print("4) Release west gate; A still has exactly one sheet total")
            await west_ctl("release", job="A")
            await asyncio.sleep(0.2)
            check(all_jobs(bench).count("A") == 1, "A appears on paper exactly once")
            check(paper(bench, "west") == [], "west journal stays empty for A")

            print("5) An unprinted old job survives a west restart on its journal")
            await dispatch("switch", printer="west")
            await bench.stop_printer("west")
            await bench.start_printer("west")
            async with client(west) as west_ctl2:
                await west_ctl2("fault", job="D", hold="before", drop_ack=False)
                await dispatch("submit", job="D", label="LABEL D")
                await observe(west, "D", "before_output")
                await bench.stop_printer("west")
                await asyncio.sleep(0.15)
                check(paper(bench, "west") == [], "D produced no paper before restart")
                await bench.start_printer("west")
                done = await wait_printed(dispatch, "D")
                check(done["receipt"] == {"printer": "west", "sheet": 1},
                      "D converges to one west sheet after restart")
                check(all_jobs(bench).count("D") == 1, "D appears exactly once")

            print("6) West prints W then drops ack; east also holds a same-number sheet")
            # Reuse the east journal's numbering: east is already at sheet 3,
            # so drive both devices up to a shared number to prove wrong_sheet
            # is keyed on the physical (printer, sheet), not the number alone.
            async with client(west) as west_ctl3, client(east) as east_ctl:
                await west_ctl3("fault", job="W", hold="after", drop_ack=True)
                await dispatch("submit", job="W", label="LABEL W")
                await observe(west, "W", "after_output")
                w = await wait_printed(dispatch, "W")
                west_w_sheet = w["receipt"]["sheet"]
                check(w["receipt"]["printer"] == "west" and west_w_sheet >= 1,
                      "status reports the real west sheet despite the dropped ack")
                # Give east a sheet with the same number, physically on east.
                east_job = f"E{west_w_sheet}"
                await dispatch("switch", printer="east")
                while True:
                    existing = max((r["sheet"] for r in paper(bench, "east")), default=0)
                    if existing >= west_w_sheet:
                        break
                    await dispatch("submit", job=f"{east_job}-{existing}", label="E")
                    await asyncio.sleep(0.05)
                east_same = next(r for r in paper(bench, "east")
                                 if r["sheet"] == west_w_sheet)
                check(east_same["sheet"] == west_w_sheet,
                      f"east also physically holds sheet {west_w_sheet}")

                print("7) Pickup validation and wrong-sheet / race / idempotency")
                check(await dispatch("pickup", job="W", printer="east",
                                     sheet=west_w_sheet, collector="crew-1")
                      == {"ok": False, "error": "wrong_sheet"},
                      "scanning east's same-number sheet for W is wrong_sheet")
                check(await dispatch("pickup", job="nope", printer="west",
                                     sheet=west_w_sheet, collector="crew-1")
                      == {"ok": False, "error": "unknown_job"}, "unknown job")
                check(await dispatch("pickup", job="W", printer="west",
                                     sheet=west_w_sheet + 99, collector="crew-1")
                      == {"ok": False, "error": "wrong_sheet"},
                      "a wrong sheet number on the right printer is wrong_sheet")

                # A not-ready job on top of the real validation path.
                async with client(west) as west_ctl4:
                    await west_ctl4("fault", job="later", hold="before", drop_ack=False)
                    await dispatch("switch", printer="west")
                    await dispatch("submit", job="later", label="LATER")
                    check(await dispatch("pickup", job="later", printer="west",
                                         sheet=1, collector="crew-1")
                          == {"ok": False, "error": "not_ready"}, "not_ready job")
                    await west_ctl4("release", job="later")

                async with client(spool) as c1, client(spool) as c2:
                    results = await asyncio.gather(
                        c1("pickup", job="W", printer="west", sheet=west_w_sheet,
                           collector="crew-x"),
                        c2("pickup", job="W", printer="west", sheet=west_w_sheet,
                           collector="crew-y"),
                    )
                winners = [r for r in results if r["ok"]]
                check(len(winners) == 1, "exactly one racing collector wins")
                winner = winners[0]["collector"]
                retry = await dispatch("pickup", job="W", printer="west",
                                       sheet=west_w_sheet, collector=winner)
                check(retry["ok"] and retry["collector"] == winner,
                      "the winning collector's retry returns the original result")
                other = "crew-y" if winner == "crew-x" else "crew-x"
                check(await dispatch("pickup", job="W", printer="west",
                                     sheet=west_w_sheet, collector=other)
                      == {"ok": False, "error": "picked_up"},
                      "the losing collector now gets picked_up")

                print("8) Release the held west ack; journals and states re-verified")
                await west_ctl3("release", job="W")
                await asyncio.sleep(0.2)
                check(all_jobs(bench).count("W") == 1, "W still has one physical sheet")
                check((await dispatch("status", job="W"))["state"] == "printed",
                      "W remains printed on the original connection")

        check(bench.daemon.pid == pid_before, "PID unchanged through the whole run")
    print("\nALL ACCEPTANCE CHECKS PASSED")


if __name__ == "__main__":
    asyncio.run(main())
