"""Linux acceptance walkthrough for the chunked LR1 raster protocol.

Reproduces the dispatch-bench brief end to end:

* west is the switch-selected machine and a large craft image is uploaded
  with its final slice held back; ordinary text jobs still print for real
  on west while the upload is paused;
* the craft image's fully black last row makes the original orientation
  fail every west limit and the east black cap, while a clockwise 90
  rotation fits east (paper width = image height, each line = one source
  column); the unique raster sheet therefore lands on east with the
  independently rotated digest in its four-field journal record;
* bad-CRC, CRC-correct row-crossing and non-strict-Base64 inputs are
  rejected with bad_raster and release the upload; the workbench connection
  stays usable for health and real text submission;
* after the legal upload is admitted, east is held at its pre-output gate, a
  small bad image and a second valid image are attempted (bad_raster and
  queue_full respectively), switches never move the fixed raster job, and
  releasing the gate produces the one east raster sheet that old status and
  pickup entrances confirm;
* a metered pair of transparent proxies proves that from the moment the last
  slice is sent until first paper the spool sends at most 32 KiB of
  application data to both device control sockets even for a ~512 KiB image
  (the bulk was pipelined slice-by-slice during the upload);
* text-only fixtures answer a valid raster end with no_raster_printer.

Run from the repository root:

    python3 -B acceptance_raster.py
"""

import asyncio
import base64
import hashlib
import json
import os
import shutil
import struct
import subprocess
import sys
import tempfile
import zlib
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from demo import client, read_paper  # noqa: E402
from raster import encode_lr1  # noqa: E402
from wire import exchange  # noqa: E402


def check(cond, detail):
    if not cond:
        raise AssertionError(detail)
    print(f"  ok: {detail}")


def b64(data):
    return base64.b64encode(data).decode("ascii")


# ---------------------------------------------------------------------------
# Independent oracle: rotation + digest written straight from the brief.
# ---------------------------------------------------------------------------

def independent_cw_label(width, height, pixels):
    """Build the expected journal label for a clockwise-rotated print."""
    out_w, out_h = height, width
    rotated = [[0] * out_w for _ in range(out_h)]
    for y in range(height):
        for x in range(width):
            # Standard clockwise mapping: source (x, y) -> output
            # (height - 1 - y, x).
            rotated[x][height - 1 - y] = pixels[y][x]
    hasher = hashlib.sha256()
    hasher.update(struct.pack("<HH", out_w, out_h))
    for row in rotated:
        packed = bytearray((out_w + 7) // 8)
        for x, colour in enumerate(row):
            if colour:
                packed[x >> 3] |= 0x80 >> (x & 7)
        hasher.update(bytes(packed))
    return f"LR1:{out_w}x{out_h}:{hasher.hexdigest()}"


def craft_pixels(width=2048, height=512):
    rows = [[0] * width for _ in range(height)]
    for x in range(10):
        rows[10][x] = 1
    for x in range(100, 110):
        rows[20][x] = 1
    rows[height - 1] = [1] * width  # the black last row
    return rows


CRAFT_W, CRAFT_H = 2048, 512
CRAFT_PIXELS = craft_pixels()
CRAFT_LR1 = encode_lr1(CRAFT_W, CRAFT_H, CRAFT_PIXELS)
CRAFT_CW_W, CRAFT_CW_H = CRAFT_H, CRAFT_W  # clockwise rotation swaps dims
CRAFT_CW_LABEL = independent_cw_label(CRAFT_W, CRAFT_H, CRAFT_PIXELS)
CRAFT_RASTER = {"west": (256, 8), "east": (4096, 256)}
GENEROUS_RASTER = {"west": (4096, 4096), "east": (4096, 4096)}


def crossing_lr1():
    # width 4, height 1; one run control 0x84 advertises length 5, crossing
    # the four-pixel row; CRC is correct so the row check is what fails.
    body = b"LR1" + struct.pack("<HH", 4, 1) + bytes([0x84])
    return body + struct.pack("<I", zlib.crc32(body) & 0xFFFFFFFF)


# ---------------------------------------------------------------------------
# Transparent byte counter between spool and a real fixture socket.
# ---------------------------------------------------------------------------

class MeterProxy:
    def __init__(self, listen, upstream):
        self.listen = str(listen)
        self.upstream = str(upstream)
        self.window_bytes = 0
        self.active = False
        self.capture = bytearray()
        self.server = None

    async def start(self):
        self.server = await asyncio.start_unix_server(self._handle, path=self.listen)

    async def stop(self):
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()
        try:
            Path(self.listen).unlink()
        except OSError:
            pass

    def reset(self):
        self.window_bytes = 0
        self.capture = bytearray()
        self.active = True

    def stop_window(self):
        self.active = False

    async def _handle(self, spool_reader, spool_writer):
        try:
            up_reader, up_writer = await asyncio.open_unix_connection(self.upstream)
        except OSError:
            # Late connection during teardown after the real fixture unlinked.
            spool_writer.close()
            return

        async def forward_spool_to_fixture():
            try:
                while True:
                    data = await spool_reader.read(65536)
                    if not data:
                        break
                    if self.active:
                        self.window_bytes += len(data)
                        self.capture.extend(data)
                    up_writer.write(data)
                    await up_writer.drain()
            except ConnectionError:
                pass
            finally:
                up_writer.close()

        async def forward_fixture_to_spool():
            try:
                while True:
                    data = await up_reader.read(65536)
                    if not data:
                        break
                    spool_writer.write(data)
                    await spool_writer.drain()
            except ConnectionError:
                pass
            finally:
                spool_writer.close()

        await asyncio.gather(forward_spool_to_fixture(),
                             forward_fixture_to_spool())


# ---------------------------------------------------------------------------
# Bench: two raster-capable fixtures + dual spool, optional metering proxies.
# ---------------------------------------------------------------------------

class WalkBench:
    def __init__(self, raster=None, meter=False, keep=False):
        self.keep = keep or os.environ.get("RASTER_ACCEPT_KEEP") == "1"
        self.root = Path(tempfile.mkdtemp(prefix="raster-accept-"))
        self.sock = self.root / "sock"
        self.books = {"west": self.root / "west-book",
                      "east": self.root / "east-book"}
        self.logs_dir = self.root / "logs"
        self.sock.mkdir()
        for directory in self.books.values():
            directory.mkdir()
        self.logs_dir.mkdir()
        self.raster = dict(raster or {})
        self.meter = meter
        self.real_sock = {
            name: self.sock / f"{name}.real.sock" for name in ("west", "east")}
        self.proxy_sock = {
            name: self.sock / f"{name}.proxy.sock" for name in ("west", "east")}
        self.spool_sock = self.sock / "spool.sock"
        self.paper = {name: self.books[name] / "paper.ndjson"
                      for name in ("west", "east")}
        for path in self.paper.values():
            path.touch()
        self.proxies = {}
        self.children = []
        self.log_handles = []
        self.spool_child = None

    def device_socket(self, name):
        return self.proxy_sock[name] if self.meter else self.real_sock[name]

    async def start(self):
        if self.meter:
            for name in ("west", "east"):
                proxy = MeterProxy(self.proxy_sock[name], self.real_sock[name])
                await proxy.start()
                self.proxies[name] = proxy
        devices = []
        for name in ("west", "east"):
            log = open(self.logs_dir / f"{name}.log", "wb")
            self.log_handles.append(log)
            command = [sys.executable, "-B", str(ROOT / "printer_fixture.py"),
                       "--socket", str(self.real_sock[name]), "--name", name,
                       "--paper", str(self.paper[name])]
            if name in self.raster:
                width, black = self.raster[name]
                command += ["--raster-width", str(width),
                             "--raster-black", str(black)]
            child = await asyncio.create_subprocess_exec(
                *command, cwd=str(ROOT), stdout=log,
                stderr=subprocess.STDOUT)
            self.children.append(child)
            devices.append({"printer": name,
                            "socket": str(self.device_socket(name)),
                            "paper": str(self.paper[name])})
        devices_path = self.root / "devices.json"
        devices_path.write_text(json.dumps(devices), encoding="utf-8")
        spool_log = open(self.logs_dir / "spool.log", "wb")
        self.log_handles.append(spool_log)
        self.spool_child = await asyncio.create_subprocess_exec(
            sys.executable, "-B", str(ROOT / "spool.py"),
            "--socket", str(self.spool_sock),
            "--device", str(self.device_socket("west")),
            "--devices", str(devices_path), "--ack-timeout", "2",
            cwd=str(ROOT), stdout=spool_log, stderr=subprocess.STDOUT)
        self.children.append(self.spool_child)
        await self._wait_ready(self.spool_sock)
        for name in ("west", "east"):
            await self._wait_ready(self.real_sock[name])
        async with client(self.spool_sock) as d:
            async with asyncio.timeout(10):
                while True:
                    reply = await d("printers")
                    states = {e["printer"]: e["online"]
                              for e in reply["printers"]}
                    if states.get("west") and states.get("east"):
                        break
                    await asyncio.sleep(0.05)

    async def _wait_ready(self, path, seconds=10):
        async with asyncio.timeout(seconds):
            while True:
                if any(child.returncode is not None for child in self.children):
                    raise RuntimeError(f"service exited early; logs in {self.logs_dir}")
                try:
                    reply = await exchange(path, {"op": "health"})
                except OSError:
                    await asyncio.sleep(0.02)
                    continue
                if isinstance(reply, dict) and reply.get("ok"):
                    return
                await asyncio.sleep(0.02)

    def dispatch(self):
        return client(self.spool_sock)

    def ctl(self, name):
        return client(self.real_sock[name])

    def rows(self, name):
        path = self.paper[name]
        return read_paper(path) if path.exists() else []

    def raster_rows(self, name):
        return [row for row in self.rows(name)
                if isinstance(row.get("label"), str)
                and row["label"].startswith("LR1:")]

    async def stop(self):
        for child in self.children:
            if child.returncode is None:
                child.terminate()
        for child in self.children:
            try:
                await asyncio.wait_for(child.wait(), 4)
            except TimeoutError:
                child.kill()
                await child.wait()
        for handle in self.log_handles:
            try:
                handle.close()
            except OSError:
                pass
        for proxy in self.proxies.values():
            await proxy.stop()
        if not self.keep:
            shutil.rmtree(self.root, ignore_errors=True)
        else:
            print(f"  (kept bench directory: {self.root})")


async def wait_status(dispatch, job, state="printed", seconds=15):
    async with asyncio.timeout(seconds):
        while True:
            reply = await dispatch("status", job=job)
            if reply.get("state") == state:
                return reply
            await asyncio.sleep(0.02)


async def wait_phase(path, job, phase, seconds=10):
    async with asyncio.timeout(seconds):
        while True:
            reply = await exchange(path, {"op": "observe", "job": job})
            if reply.get("phase") == phase:
                return
            await asyncio.sleep(0.02)


async def upload_parts(dispatch, job, lr1, chunk_size=2048,
                       begin=True, end=True):
    if begin:
        begin_reply = await dispatch("raster_begin")
        assert begin_reply == {"ok": True}, begin_reply
    parts = [lr1[i:i + chunk_size] for i in range(0, len(lr1), chunk_size)]
    for part in parts:
        reply = await dispatch("raster_chunk", data=b64(part))
        assert reply == {"ok": True}, reply
    if end:
        return await dispatch("raster_end", job=job)
    return parts


# ---------------------------------------------------------------------------
# Phase A: held last slice, ordinary printing, craft routing, corruption, retry.
# ---------------------------------------------------------------------------

async def phase_held_upload():
    print("Phase A: held last slice while ordinary jobs print; craft routes east cw")
    bench = WalkBench(raster=CRAFT_RASTER)
    await bench.start()
    try:
        async with bench.dispatch() as d, bench.dispatch() as d_text:
            parts = [CRAFT_LR1[i:i + 2048]
                     for i in range(0, len(CRAFT_LR1), 2048)]
            check(len(parts) >= 2 and len(parts[-1]) < 2048,
                  f"craft image splits into {len(parts)} slices, tail {len(parts[-1])}B")
            check(await d("raster_begin") == {"ok": True}, "raster_begin ok")
            for part in parts[:-1]:
                check(await d("raster_chunk", data=b64(part)) == {"ok": True},
                      "earlier craft chunk accepted")
            # Last slice intentionally not sent yet.
            for job_id, text in (("plain-1", "PLAIN ONE"), ("plain-2", "PLAIN TWO")):
                reply = await d_text("submit", job=job_id, label=text)
                check(reply["state"] == "queued", f"{job_id} queued during upload")
            for job_id, sheet in (("plain-1", 1), ("plain-2", 2)):
                done = await wait_status(d_text, job_id)
                check(done["receipt"] == {"printer": "west", "sheet": sheet},
                      f"{job_id} really prints on west sheet {sheet} while the "
                      "raster last slice is held")
            check(bench.raster_rows("west") == [] and bench.raster_rows("east") == [],
                  "no raster sheet exists before raster_end")

            # Release the held last slice and complete the upload.
            check(await d("raster_chunk", data=b64(parts[-1])) == {"ok": True},
                  "held last chunk accepted")
            end = await d("raster_end", job="held-craft")
            check(end == {"ok": True, "job": "held-craft", "state": "queued",
                          "receipt": None}, f"raster_end mirrors submit: {end}")
            done = await wait_status(d, "held-craft")
            check(done["receipt"] == {"printer": "east", "sheet": 1},
                  "craft image routed to east sheet 1 (west cannot fit either orientation)")

        east_raster = bench.raster_rows("east")
        west_raster = bench.raster_rows("west")
        check(len(east_raster) == 1 and east_raster[0]["job"] == "held-craft",
              "the two paper books hold exactly one raster sheet, on east")
        check(west_raster == [], "west book has no raster sheet")
        record = east_raster[0]
        check(set(record) == {"printer", "sheet", "job", "label"},
              "paper record keeps exactly the four fields")
        check(record["label"] == CRAFT_CW_LABEL,
              f"label is LR1:{CRAFT_CW_W}x{CRAFT_CW_H} with the independently "
              f"rotated digest: {record['label']}")
        check([r["job"] for r in bench.rows("west")] == ["plain-1", "plain-2"],
              "west journal order is the ordinary text jobs")

        async with bench.dispatch() as d:
            pickup = await d("pickup", job="held-craft", printer="east", sheet=1,
                             collector="crew-1")
            check(pickup["ok"] and pickup["collector"] == "crew-1",
                  "old pickup entrance confirms the raster sheet")
            status = await d("status", job="held-craft")
            check(status["state"] == "printed"
                  and status["receipt"] == {"printer": "east", "sheet": 1},
                  "old status query confirms the raster sheet")

            # Corrupt inputs on the still-usable workbench connection.
            bad_crc = bytearray(CRAFT_LR1)
            bad_crc[-1] ^= 0xFF
            reply = await upload_parts(d, "bad-crc", bytes(bad_crc))
            check(reply == {"ok": False, "error": "bad_raster"},
                  "same image with bad CRC is rejected as bad_raster")
            reply = await upload_parts(d, "crossing", crossing_lr1())
            check(reply == {"ok": False, "error": "bad_raster"},
                  "CRC-correct run crossing a row end is rejected as bad_raster")
            check(await d("raster_begin") == {"ok": True},
                  "upload slot released after bad_raster")
            bad_b64 = await d("raster_chunk", data="@@not-base64@@")
            check(bad_b64 == {"ok": False, "error": "bad_raster"},
                  "non-strict Base64 chunk is bad_raster at discovery")
            check((await d("health"))["active"] == 0,
                  "no job/queue/identity was created by rejected uploads")
            after = await d("submit", job="after-corrupt", label="CONNECTION ALIVE")
            check(after["state"] == "queued", "normal submit still works")
            done = await wait_status(d, "after-corrupt")
            check(done["state"] == "printed", "ordinary job prints after corruption")

            # Exact same name + pixels after printing returns the original
            # receipt and produces no second raster sheet or quota use.
            retry = await upload_parts(d, "held-craft", CRAFT_LR1)
            check(retry == {"ok": True, "job": "held-craft", "state": "printed",
                            "receipt": {"printer": "east", "sheet": 1}},
                  f"identical resubmission returns the original state: {retry}")
            check(len(bench.raster_rows("east")) == 1,
                  "identical resubmission emits no second raster sheet")
    finally:
        await bench.stop()


# ---------------------------------------------------------------------------
# Phase C: held east gate, switches are inert, small bad + valid attempts, release.
# ---------------------------------------------------------------------------

async def phase_gate_and_conflicts():
    print("Phase C: east pre-output gate, fixed assignment across switch, bad/small attempts")
    bench = WalkBench(raster=CRAFT_RASTER)
    await bench.start()
    try:
        async with bench.ctl("east") as east, bench.dispatch() as d:
            check(await east("fault", job="gate-craft", hold="before",
                             drop_ack=False) == {"ok": True},
                  "east pre-output gate armed for the raster job")
            end = await upload_parts(d, "gate-craft", CRAFT_LR1)
            check(end["ok"] is True and end["state"] == "queued",
                  f"legal craft upload admitted: {end}")
            await wait_phase(bench.real_sock["east"], "gate-craft", "before_output")
            check(True, "east raster attempt is stuck at the pre-output gate")

            check(await d("switch", printer="east")
                  == {"ok": True, "printer": "east"}, "switch to east succeeds")
            check(await d("switch", printer="west")
                  == {"ok": True, "printer": "west"}, "switch back to west succeeds")

            text = await d("submit", job="gate-text", label="WHILE GATE HELD")
            check(text["state"] == "queued", "text job submitted while east gate held")
            text_done = await wait_status(d, "gate-text")
            check(text_done["receipt"] == {"printer": "west", "sheet": 1},
                  "text job prints on west behind the unrelated east gate")

            small_bad = bytearray(encode_lr1(8, 8, [[0] * 8 for _ in range(8)]))
            small_bad[-1] ^= 0xFF
            bad = await upload_parts(d, "small-bad", bytes(small_bad))
            check(bad == {"ok": False, "error": "bad_raster"},
                  "small bad image during the held raster slot is bad_raster "
                  "(image validation precedes capacity)")
            valid_small = encode_lr1(8, 8, [[(x + y) & 1 for x in range(8)]
                                             for y in range(8)])
            full = await upload_parts(d, "small-valid", valid_small)
            check(full == {"ok": False, "error": "queue_full"},
                  "a second valid raster while one is unprinted returns queue_full")

            check(await east("release", job="gate-craft") == {"ok": True},
                  "east gate released")
            done = await wait_status(d, "gate-craft")
            check(done["receipt"] == {"printer": "east", "sheet": 1},
                  "held craft raster completes on east sheet 1")
            await wait_phase(bench.real_sock["east"], "gate-craft", "ack_ready")

        east_raster = bench.raster_rows("east")
        west_raster = bench.raster_rows("west")
        check(len(east_raster) == 1 and east_raster[0]["job"] == "gate-craft",
              "unique raster paper is the released gate job on east")
        check(west_raster == [], "no raster paper on west")
        check(east_raster[0]["label"] == CRAFT_CW_LABEL,
              "gate-phase sheet carries the independent rotated digest")
        check([r["job"] for r in bench.rows("west")] == ["gate-text"],
              "west book holds only the text job")

        async with bench.dispatch() as d:
            pk = await d("pickup", job="gate-craft", printer="east", sheet=1,
                         collector="crew-9")
            check(pk["ok"] and pk["collector"] == "crew-9",
                  "old pickup entrance collects the gated raster sheet")
            other = await d("pickup", job="gate-craft", printer="east", sheet=1,
                            collector="crew-10")
            check(other == {"ok": False, "error": "picked_up"},
                  "a second collector is rejected as picked_up")
    finally:
        await bench.stop()


# ---------------------------------------------------------------------------
# Phase D: the 32 KiB last-chunk-to-print control-traffic budget.
# ---------------------------------------------------------------------------

async def phase_traffic_budget():
    print("Phase D: metered device control traffic for a ~512 KiB image")
    bench = WalkBench(raster=GENEROUS_RASTER, meter=True)
    await bench.start()
    try:
        width, height = 2048, 256
        pixels = [[(x + y) & 1 for x in range(width)] for y in range(height)]
        big = encode_lr1(width, height, pixels)
        check(len(big) > 32 * 1024 * 8,
              f"test image is {len(big)} bytes, far above 32 KiB")
        async with bench.ctl("west") as ctl, bench.dispatch() as d:
            await ctl("fault", job="traffic", hold="before", drop_ack=False)
            parts = [big[i:i + 2048] for i in range(0, len(big), 2048)]
            await d("raster_begin")
            for part in parts[:-1]:
                reply = await d("raster_chunk", data=b64(part))
                assert reply == {"ok": True}, reply
            # Meter starts at the instant the final slice is sent.
            bench.proxies["west"].reset()
            bench.proxies["east"].reset()
            check(await d("raster_chunk", data=b64(parts[-1])) == {"ok": True},
                  "final big chunk accepted")
            end = await d("raster_end", job="traffic")
            check(end["ok"] is True, f"big image admitted: {end}")
            await wait_phase(bench.real_sock["west"], "traffic", "before_output")
            await ctl("release", job="traffic")
            async with asyncio.timeout(15):
                while True:
                    if any(r.get("job") == "traffic" for r in bench.rows("west")):
                        break
                    await asyncio.sleep(0.02)
            bench.proxies["west"].stop_window()
            bench.proxies["east"].stop_window()
            window = bench.proxies["west"].window_bytes + \
                bench.proxies["east"].window_bytes
            print(f"  info: LR1={len(big)}B  last-chunk->print device app-data="
                  f"{window}B (west={bench.proxies['west'].window_bytes}, "
                  f"east={bench.proxies['east'].window_bytes})")
            check(window <= 32 * 1024,
                  f"spool-to-device app data in the window is {window}B <= 32768B")
            capture = bytes(bench.proxies["west"].capture) + \
                bytes(bench.proxies["east"].capture)
            check(b"raster_print" in capture and b"traffic" in capture
                  and b'"orientation":"none"' in capture,
                  "window capture contains the tail raster control/commit bytes")
            done = await wait_status(d, "traffic")
            check(done["state"] == "printed", "big raster reaches printed state")
        raster_rows = bench.raster_rows("west")
        check(len(raster_rows) == 1 and raster_rows[0]["job"] == "traffic",
              "the big image produced exactly one west raster sheet")
    finally:
        await bench.stop()


# ---------------------------------------------------------------------------
# Phase E: text-only fixtures have no raster qualification.
# ---------------------------------------------------------------------------

async def phase_no_printer():
    print("Phase E: default text-only fixtures reject raster admission")
    bench = WalkBench(raster=None)
    await bench.start()
    try:
        async with bench.dispatch() as d:
            reply = await upload_parts(d, "ghost", CRAFT_LR1)
            check(reply == {"ok": False, "error": "no_raster_printer"},
                  "no raster-capable online machine -> no_raster_printer")
            check(await d("health") == {"ok": True, "active": 0},
                  "failed raster admission leaves no active job")
    finally:
        await bench.stop()


async def main():
    await phase_held_upload()
    await phase_gate_and_conflicts()
    await phase_traffic_budget()
    await phase_no_printer()
    print("\nALL RASTER ACCEPTANCE CHECKS PASSED")


if __name__ == "__main__":
    asyncio.run(main())
