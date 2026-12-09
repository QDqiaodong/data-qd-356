"""Integration and codec tests for the LR1 chunked raster protocol."""

import asyncio
import base64
import hashlib
import json
import struct
import unittest
from pathlib import Path

from demo import client, dual_bench, read_paper, wait_for_request
from raster import (
    RasterError,
    decode_chunk,
    encode_lr1,
    parse_lr1,
)
from wire import exchange


ROOT = Path(__file__).resolve().parent.parent


# ---------------------------------------------------------------------------
# Independent oracle helpers (written from the spec, not using raster.rotate)
# ---------------------------------------------------------------------------

def cw_rotated_packed(w, h, pixels):
    """Independent clockwise 90 rotation + MSB-first packing."""
    ow, oh = h, w
    rows = []
    for yp in range(oh):
        buf = bytearray((ow + 7) // 8)
        for xp in range(ow):
            src_x = yp
            src_y = h - 1 - xp
            if pixels[src_y][src_x]:
                buf[xp >> 3] |= 0x80 >> (xp & 7)
        rows.append(bytes(buf))
    return ow, oh, rows


def digest_of(ow, oh, rows):
    hsh = hashlib.sha256()
    hsh.update(struct.pack("<HH", ow, oh))
    for row in rows:
        hsh.update(row)
    return hsh.hexdigest()


def craft_pixels(w=2048, h=512):
    """Sparse artwork plus a fully black last row.

    The black last row makes original orientation violate any black cap below
    ``w``; after a clockwise turn it becomes one black pixel per output line,
    so only a tall paper width (``h``) is needed.
    """
    rows = [[0] * w for _ in range(h)]
    for x in range(10):
        rows[10][x] = 1
    for x in range(100, 110):
        rows[20][x] = 1
    rows[h - 1] = [1] * w
    return rows


CRAFT_W, CRAFT_H = 2048, 512
CRAFT_PIXELS = craft_pixels()
CRAFT_LR1 = encode_lr1(CRAFT_W, CRAFT_H, CRAFT_PIXELS)
CRAFT_CW_W, CRAFT_CW_H, CRAFT_CW_ROWS = cw_rotated_packed(
    CRAFT_W, CRAFT_H, CRAFT_PIXELS)
CRAFT_CW_DIGEST = digest_of(CRAFT_CW_W, CRAFT_CW_H, CRAFT_CW_ROWS)
CRAFT_CW_LABEL = f"LR1:{CRAFT_CW_W}x{CRAFT_CW_H}:{CRAFT_CW_DIGEST}"

# west cannot fit the craft image in either orientation; east fits only cw.
CRAFT_RASTER = {"west": (256, 8), "east": (4096, 256)}
GENEROUS_RASTER = {"west": (4096, 4096), "east": (4096, 4096)}


def b64(chunk):
    return base64.b64encode(chunk).decode("ascii")


async def send_upload(dispatch, job, lr1, chunk_size=2048,
                      end=True, bad_crc=False, hold_last=False):
    await dispatch("raster_begin")
    parts = [lr1[i:i + chunk_size] for i in range(0, len(lr1), chunk_size)]
    last = None
    for index, part in enumerate(parts):
        if hold_last and index == len(parts) - 1:
            last = part
            continue
        payload = bytearray(part)
        if bad_crc and index == len(parts) - 1 and not hold_last:
            # Flip a byte inside the final slice (the CRC lives at the tail).
            payload[-1] ^= 0xFF
        await dispatch("raster_chunk", data=base64.b64encode(bytes(payload)).decode())
    if hold_last:
        return last
    if end:
        return await dispatch("raster_end", job=job)
    return None


async def wait_status(dispatch, job, state="printed", seconds=12):
    return await wait_for_request(
        lambda: dispatch("status", job=job),
        lambda reply: reply.get("state") == state, seconds=seconds)


async def observe_phase(device_path, job, phase, seconds=10):
    from wire import exchange
    return await wait_for_request(
        lambda: exchange(device_path, {"op": "observe", "job": job}),
        lambda reply: reply.get("phase") == phase, seconds=seconds)


def raster_records(bench):
    out = []
    for name in ("west", "east"):
        path = bench.specs[name][1]
        for row in read_paper(path):
            if isinstance(row.get("label"), str) and row["label"].startswith("LR1:"):
                out.append((name, row))
    return out


class RasterCodecTest(unittest.TestCase):
    def test_roundtrip_and_independent_rotation_vector(self):
        pixels = [[1, 0, 1, 0], [0, 1, 0, 1], [1, 1, 1, 1]]
        lr1 = encode_lr1(4, 3, pixels)
        image = parse_lr1(lr1)
        self.assertEqual((image.width, image.height), (4, 3))
        self.assertEqual(image.packed_rows, [b"\xa0", b"\x50", b"\xf0"])
        ow, oh, rows = cw_rotated_packed(4, 3, pixels)
        # Source is 4 wide x 3 tall -> CW output is 3 wide x 4 tall.
        self.assertEqual((ow, oh), (3, 4))
        # out(yp, xp) = src(x=yp, y=h-1-xp), packed MSB-first.
        expected = []
        for yp in range(4):
            buf = bytearray(1)
            for xp in range(3):
                if pixels[2 - xp][yp]:
                    buf[0] |= 0x80 >> xp
            expected.append(bytes(buf))
        self.assertEqual(rows, expected)

    def test_strict_chunk_decoder(self):
        self.assertEqual(decode_chunk(b64(b"x" * 2048).encode() if False
                                      else b64(b"x" * 2048)), b"x" * 2048)
        for bad in ("", "AAA", "AB==", "A===", "not base64!!",
                    b64(b"x" * 2049)):
            with self.assertRaises(RasterError):
                decode_chunk(bad)

    def test_corruptions_are_rejected(self):
        lr1 = CRAFT_LR1
        bad = bytearray(lr1)
        bad[-1] ^= 0x01
        with self.assertRaises(RasterError):
            parse_lr1(bytes(bad))
        # CRC-correct run crossing a row end.
        crossing = b"LR1" + struct.pack("<HH", 4, 1) + bytes([0x84])
        crossing += struct.pack("<I", __import__("zlib").crc32(crossing) & 0xFFFFFFFF)
        with self.assertRaises(RasterError):
            parse_lr1(crossing)
        with self.assertRaises(RasterError):
            parse_lr1(b"LR1" + struct.pack("<HH", 2049, 1) + b"\0" * 8)


class RasterProtocolTest(unittest.IsolatedAsyncioTestCase):
    async def test_original_orientation_routes_to_current_west_and_labels(self):
        async with dual_bench(ack_timeout="2", start=("west", "east"),
                              raster=GENEROUS_RASTER) as bench:
            async with client(bench.spool_path) as dispatch:
                pixels = [[1, 0, 1, 0], [0, 1, 0, 1], [1, 1, 1, 1]]
                lr1 = encode_lr1(4, 3, pixels)
                reply = await send_upload(dispatch, "r-small", lr1, chunk_size=7)
                self.assertEqual(reply, {"ok": True, "job": "r-small",
                                         "state": "queued", "receipt": None})
                done = await wait_status(dispatch, "r-small")
                self.assertEqual(done["receipt"], {"printer": "west", "sheet": 1})
            records = raster_records(bench)
            self.assertEqual(len(records), 1)
            name, row = records[0]
            self.assertEqual(name, "west")
            image = parse_lr1(lr1)
            from raster import raster_label
            self.assertEqual(row["label"],
                             raster_label(4, 3, image.packed_rows))
            self.assertEqual(set(row), {"printer", "sheet", "job", "label"})
            async with client(bench.spool_path) as dispatch:
                pickup = await dispatch("pickup", job="r-small", printer="west",
                                        sheet=1, collector="crew-1")
                self.assertTrue(pickup["ok"])
                self.assertEqual(pickup["collector"], "crew-1")

    async def test_craft_image_routes_east_cw_and_digest_is_rotated(self):
        async with dual_bench(ack_timeout="2", start=("west", "east"),
                              raster=CRAFT_RASTER) as bench:
            west_ctl = bench.specs["west"][0]
            east_ctl = bench.specs["east"][0]
            async with client(bench.spool_path) as dispatch, \
                    client(east_ctl) as east:
                # Hold east before output for the raster job before admission.
                self.assertEqual(await east("fault", job="craft-1",
                                             hold="before", drop_ack=False),
                                 {"ok": True})
                reply = await send_upload(dispatch, "craft-1", CRAFT_LR1,
                                          chunk_size=2048)
                self.assertEqual(reply["ok"], True)
                self.assertEqual(reply["state"], "queued")
                # Selection must be east with clockwise rotation despite west
                # remaining the switch-selected machine.
                await observe_phase(east_ctl, "craft-1", "before_output")
                # A later switch must not move the fixed raster assignment.
                self.assertEqual(await dispatch("switch", printer="east"),
                                 {"ok": True, "printer": "east"})
                self.assertEqual(await dispatch("switch", printer="west"),
                                 {"ok": True, "printer": "west"})
                # A small bad image can be uploaded while the good raster job
                # occupies the accepted-but-unprinted slot: image validation
                # runs before capacity and returns bad_raster.
                small_bad = bytearray(encode_lr1(8, 8, [[0] * 8 for _ in range(8)]))
                small_bad[-1] ^= 0xFF
                bad_reply = await send_upload(
                    dispatch, "small-bad", bytes(small_bad))
                self.assertEqual(bad_reply,
                                 {"ok": False, "error": "bad_raster"})
                # The dispatch connection is still fully usable.
                self.assertEqual((await dispatch("health"))["ok"], True)
                text = await dispatch("submit", job="text-during-hold",
                                      label="TEXT WHILE HELD")
                self.assertEqual(text["state"], "queued")
                # Release the east gate; the craft sheet prints exactly once.
                self.assertEqual(await east("release", job="craft-1"),
                                 {"ok": True})
                done = await wait_status(dispatch, "craft-1")
                self.assertEqual(done["state"], "printed")
                self.assertEqual(done["receipt"],
                                 {"printer": "east", "sheet": 1})
                await wait_status(dispatch, "text-during-hold")
            records = raster_records(bench)
            self.assertEqual([(n, r["job"]) for n, r in records],
                             [("east", "craft-1")])
            label = records[0][1]["label"]
            self.assertEqual(label, CRAFT_CW_LABEL)
            self.assertTrue(label.startswith(f"LR1:{CRAFT_CW_W}x{CRAFT_CW_H}:"))
            # Old query and pickup entrances confirm the sheet.
            async with client(bench.spool_path) as dispatch:
                status = await dispatch("status", job="craft-1")
                self.assertEqual(status["receipt"],
                                 {"printer": "east", "sheet": 1})
                pickup = await dispatch("pickup", job="craft-1", printer="east",
                                        sheet=1, collector="crew-2")
                self.assertEqual(pickup["ok"], True)
                retry = await dispatch("pickup", job="craft-1", printer="east",
                                       sheet=1, collector="crew-2")
                self.assertEqual(retry, pickup)
                other = await dispatch("pickup", job="craft-1", printer="east",
                                       sheet=1, collector="crew-3")
                self.assertEqual(other, {"ok": False, "error": "picked_up"})
            # The text job went to west (the switch selection at submit time).
            west_jobs = [r["job"] for r in read_paper(bench.specs["west"][1])]
            self.assertIn("text-during-hold", west_jobs)
            east_jobs = [r["job"] for r in read_paper(bench.specs["east"][1])]
            self.assertEqual(east_jobs, ["craft-1"])

    async def test_request_shapes_return_bad_request(self):
        async with dual_bench(start=("west", "east"), raster=GENEROUS_RASTER) as bench:
            async with client(bench.spool_path) as d:
                cases = [
                    {"op": "raster_begin", "extra": 1},
                    {"op": "raster_begin", "job": "x"},
                    {"op": "raster_chunk"},
                    {"op": "raster_chunk", "data": 1},
                    {"op": "raster_chunk", "data": "AA==", "extra": 1},
                    {"op": "raster_end"},
                    {"op": "raster_end", "job": "bad id!"},
                    {"op": "raster_end", "job": "j", "extra": 1},
                    {"op": "raster_chunk", "data": b64(b"x")},  # data not str
                ]
                for message in cases:
                    if message["op"] == "raster_chunk" and not isinstance(
                            message.get("data"), str):
                        reply = await d(**message)
                    else:
                        reply = await d(**message)
                    self.assertEqual(reply, {"ok": False, "error": "bad_request"},
                                    f"{message} -> {reply}")
                # Ordering: chunk/end without begin.
                self.assertEqual(await d("raster_chunk", data=b64(b"abc")),
                                 {"ok": False, "error": "bad_request"})
                self.assertEqual(await d("raster_end", job="j"),
                                 {"ok": False, "error": "bad_request"})
                # Begin still works after all the rejected frames.
                self.assertEqual(await d("raster_begin"), {"ok": True})

    async def test_bad_crc_and_crossing_are_bad_raster_and_release(self):
        async with dual_bench(ack_timeout="2", start=("west", "east"),
                              raster=GENEROUS_RASTER) as bench:
            async with client(bench.spool_path) as d:
                # Bad CRC on an otherwise well-formed image.
                clean = encode_lr1(16, 4, [[0] * 16 for _ in range(4)])
                bad_crc = bytearray(clean)
                bad_crc[-1] ^= 0xFF
                reply = await send_upload(d, "bad-crc", bytes(bad_crc))
                self.assertEqual(reply, {"ok": False, "error": "bad_raster"})

                # A non-strict-Base64 chunk is rejected at discovery and the
                # upload slot is released.
                self.assertEqual(await d("raster_begin"), {"ok": True})
                bad_b64 = await d("raster_chunk", data="not base64!!")
                self.assertEqual(bad_b64, {"ok": False, "error": "bad_raster"})

                # CRC-correct but a run crosses the row end.
                import zlib
                cross = b"LR1" + struct.pack("<HH", 4, 1) + bytes([0x84])
                cross += struct.pack("<I", zlib.crc32(cross) & 0xFFFFFFFF)
                reply2 = await send_upload(d, "cross", cross)
                self.assertEqual(reply2, {"ok": False, "error": "bad_raster"})

                # Truncated payload at end.
                reply3 = await send_upload(d, "trunc", clean[:-6])
                self.assertEqual(reply3, {"ok": False, "error": "bad_raster"})

                # The connection is still usable for health and real text work.
                self.assertEqual(await d("health"), {"ok": True, "active": 0})
                ok = await d("submit", job="after-bad", label="STILL WORKS")
                self.assertEqual(ok["state"], "queued")
                done = await wait_status(d, "after-bad")
                self.assertEqual(done["state"], "printed")
                self.assertEqual(read_paper(bench.specs["west"][1])[0]["job"],
                                 "after-bad")

    async def test_single_global_upload_slot_and_disconnect_discards(self):
        async with dual_bench(start=("west", "east"), raster=GENEROUS_RASTER) as bench:
            async with client(bench.spool_path) as c1, \
                    client(bench.spool_path) as c2:
                self.assertEqual(await c1("raster_begin"), {"ok": True})
                self.assertEqual(await c1("raster_chunk", data=b64(b"LR1")),
                                 {"ok": True})
                self.assertEqual(await c2("raster_begin"),
                                 {"ok": False, "error": "queue_full"})
            # c1 closed on context exit -> its upload is discarded.
            async with client(bench.spool_path) as c3:
                async with asyncio.timeout(8):
                    while True:
                        reply = await c3("raster_begin")
                        if reply.get("ok"):
                            break
                        self.assertEqual(reply, {"ok": False, "error": "queue_full"})
                        await asyncio.sleep(0.05)
                self.assertEqual(await c3("raster_chunk", data=b64(b"x")),
                                 {"ok": True})

    async def test_pending_raster_slot_capacity_idempotency_and_conflicts(self):
        async with dual_bench(ack_timeout="5", start=("west", "east"),
                              raster=CRAFT_RASTER) as bench:
            east_ctl = bench.specs["east"][0]
            async with client(east_ctl) as east, \
                    client(bench.spool_path) as d:
                await east("fault", job="cap-job", hold="before", drop_ack=False)
                first = await send_upload(d, "cap-job", CRAFT_LR1)
                self.assertEqual(first["state"], "queued")
                await observe_phase(east_ctl, "cap-job", "before_output")

                # A second valid image cannot be admitted while the raster
                # sheet is accepted but not physical.
                other = encode_lr1(8, 8, [[(x + y) & 1 for x in range(8)]
                                          for y in range(8)])
                second = await send_upload(d, "cap-two", other)
                self.assertEqual(second, {"ok": False, "error": "queue_full"})

                # Same name + same pixels is a retry of the original state.
                retry = await send_upload(d, "cap-job", CRAFT_LR1)
                self.assertEqual(retry["ok"], True)
                self.assertEqual(retry["job"], "cap-job")
                self.assertIsNone(retry["receipt"])
                self.assertIn(retry["state"], ("queued", "printing"))

                # Same name with different pixels conflicts.
                conflict = await send_upload(d, "cap-job", other)
                self.assertEqual(conflict, {"ok": False, "error": "job_conflict"})

                # Identity conflicts with a text job and a kit member.
                self.assertEqual(await d("submit", job="text-id", label="T"),
                                 {"ok": True, "job": "text-id",
                                  "state": "queued", "receipt": None})
                self.assertEqual(await send_upload(d, "text-id", CRAFT_LR1),
                                 {"ok": False, "error": "job_conflict"})
                kit = {"op": "kit_submit", "kit": "KX",
                       "parts": [{"job": "km1", "label": "A"},
                                 {"job": "km2", "label": "B"}]}
                self.assertEqual((await d(**kit))["ok"], True)
                self.assertEqual(await send_upload(d, "km1", CRAFT_LR1),
                                 {"ok": False, "error": "job_conflict"})

                await east("release", job="cap-job")
                done = await wait_status(d, "cap-job")
                self.assertEqual(done["receipt"], {"printer": "east", "sheet": 1})
            records = raster_records(bench)
            self.assertEqual([r[1]["job"] for r in records], ["cap-job"])

    async def test_no_qualified_printer_returns_no_raster_printer(self):
        async with dual_bench(start=("west", "east")) as bench:
            async with client(bench.spool_path) as d:
                reply = await send_upload(d, "lost", CRAFT_LR1)
                self.assertEqual(reply, {"ok": False,
                                         "error": "no_raster_printer"})
                self.assertEqual(await d("health"), {"ok": True, "active": 0})

    async def test_single_device_mode_has_no_raster_protocol(self):
        from demo import bench
        async with bench() as (spool, printer, paper):
            async with client(spool) as d:
                self.assertEqual(await d("raster_begin"),
                                 {"ok": False, "error": "bad_request"})
                self.assertEqual(await d("raster_chunk", data=b64(b"x")),
                                 {"ok": False, "error": "bad_request"})
                self.assertEqual(await d("raster_end", job="j"),
                                 {"ok": False, "error": "bad_request"})


class TrafficWindowProxy:
    """Transparent Unix proxy counting bytes the spool sends to a fixture."""

    def __init__(self, listen, upstream):
        self.listen = str(listen)
        self.upstream = str(upstream)
        self.window_bytes = 0
        self.window_active = False
        self.capture = bytearray()
        self.server = None

    async def start(self):
        self.server = await asyncio.start_unix_server(self._handle, path=self.listen)

    async def close(self):
        if self.server is not None:
            self.server.close()
            await self.server.wait_closed()
        try:
            Path(self.listen).unlink()
        except OSError:
            pass

    def reset_window(self):
        self.window_bytes = 0
        self.capture = bytearray()
        self.window_active = True

    def stop_window(self):
        self.window_active = False

    async def _handle(self, spool_reader, spool_writer):
        try:
            up_reader, up_writer = await asyncio.open_unix_connection(self.upstream)
        except OSError:
            spool_writer.close()
            return

        async def spool_to_fixture():
            try:
                while True:
                    data = await spool_reader.read(65536)
                    if not data:
                        break
                    if self.window_active:
                        self.window_bytes += len(data)
                        self.capture.extend(data)
                    up_writer.write(data)
                    await up_writer.drain()
            except ConnectionError:
                pass
            finally:
                up_writer.close()

        async def fixture_to_spool():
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

        await asyncio.gather(spool_to_fixture(), fixture_to_spool())


class TrafficWindowTest(unittest.IsolatedAsyncioTestCase):
    async def test_last_chunk_to_print_device_traffic_under_32kib(self):
        import subprocess
        import sys
        import tempfile
        import shutil

        tmp = Path(tempfile.mkdtemp(prefix="raster-traffic-"))
        sock_dir = tmp / "sock"
        book_w = tmp / "west-book"
        book_e = tmp / "east-book"
        sock_dir.mkdir(); book_w.mkdir(); book_e.mkdir()
        west_real = sock_dir / "west.real.sock"
        east_real = sock_dir / "east.real.sock"
        west_proxy = sock_dir / "west.proxy.sock"
        east_proxy = sock_dir / "east.proxy.sock"
        spool_sock = sock_dir / "spool.sock"
        west_paper = book_w / "paper.ndjson"
        east_paper = book_e / "paper.ndjson"
        west_paper.touch(); east_paper.touch()

        px_w = TrafficWindowProxy(west_proxy, west_real)
        px_e = TrafficWindowProxy(east_proxy, east_real)
        await px_w.start(); await px_e.start()

        logs = []
        procs = []
        try:
            for name, real, paper in (("west", west_real, west_paper),
                                      ("east", east_real, east_paper)):
                log = open(tmp / f"{name}.log", "wb")
                logs.append(log)
                procs.append(await asyncio.create_subprocess_exec(
                    sys.executable, "-B", ROOT / "printer_fixture.py",
                    "--socket", str(real), "--name", name, "--paper", str(paper),
                    "--raster-width", "4096", "--raster-black", "4096",
                    cwd=str(ROOT), stdout=log, stderr=subprocess.STDOUT))
            devices = [
                {"printer": "west", "socket": str(west_proxy), "paper": str(west_paper)},
                {"printer": "east", "socket": str(east_proxy), "paper": str(east_paper)},
            ]
            devices_path = tmp / "devices.json"
            devices_path.write_text(json.dumps(devices))
            spool_log = open(tmp / "spool.log", "wb")
            logs.append(spool_log)
            spool = await asyncio.create_subprocess_exec(
                sys.executable, "-B", ROOT / "spool.py",
                "--socket", str(spool_sock), "--device", str(west_proxy),
                "--devices", str(devices_path), "--ack-timeout", "2",
                cwd=str(ROOT), stdout=spool_log, stderr=subprocess.STDOUT)
            procs.append(spool)

            async def ready(path):
                async with asyncio.timeout(10):
                    while True:
                        try:
                            r = await exchange(path, {"op": "health"})
                            if isinstance(r, dict) and r.get("ok"):
                                return
                        except OSError:
                            pass
                        await asyncio.sleep(0.02)

            await ready(spool_sock)
            # Wait for both proxied fixtures to be seen by the spool.
            async with client(spool_sock) as d:
                async with asyncio.timeout(8):
                    while True:
                        pr = await d("printers")
                        states = {e["printer"]: e["online"] for e in pr["printers"]}
                        if states.get("west") and states.get("east"):
                            break
                        await asyncio.sleep(0.05)

                # Large image: 2048x256 alternating -> ~512 KiB of LR1 runs,
                # far above the 32 KiB window budget.
                w, h = 2048, 256
                pixels = [[(x + y) & 1 for x in range(w)] for y in range(h)]
                lr1 = encode_lr1(w, h, pixels)
                self.assertGreater(len(lr1), 32 * 1024 * 8)

                async with client(west_real) as ctl:
                    await ctl("fault", job="traffic", hold="before", drop_ack=False)

                await d("raster_begin")
                parts = [lr1[i:i + 2048] for i in range(0, len(lr1), 2048)]
                for part in parts[:-1]:
                    r = await d("raster_chunk", data=b64(part))
                    self.assertEqual(r, {"ok": True})

                # Start the metered window exactly when the last slice goes.
                px_w.reset_window(); px_e.reset_window()
                last_reply = await d("raster_chunk", data=b64(parts[-1]))
                self.assertEqual(last_reply, {"ok": True})
                end = await d("raster_end", job="traffic")
                self.assertEqual(end["ok"], True)

                await observe_phase(west_real, "traffic", "before_output")
                async with client(west_real) as ctl:
                    await ctl("release", job="traffic")

                async with asyncio.timeout(10):
                    while True:
                        rows = read_paper(west_paper)
                        if any(r.get("job") == "traffic" for r in rows):
                            break
                        await asyncio.sleep(0.02)
                px_w.stop_window(); px_e.stop_window()
                total_window = px_w.window_bytes + px_e.window_bytes
                print(f"\n[traffic] lr1={len(lr1)} bytes, window device "
                      f"app-data={total_window} bytes "
                      f"(west={px_w.window_bytes}, east={px_e.window_bytes})")
                self.assertLessEqual(total_window, 32 * 1024,
                                      f"window traffic {total_window} > 32KiB")
                # The tail control/commit bytes (the raster_print control with
                # job and orientation) must be part of the captured window.
                capture = bytes(px_w.capture) + bytes(px_e.capture)
                self.assertIn(b"raster_print", capture)
                self.assertIn(b"traffic", capture)
                self.assertIn(b'"orientation":"none"', capture)
                done = await wait_status(d, "traffic")
                self.assertEqual(done["state"], "printed")
        finally:
            for proc in procs:
                if proc.returncode is None:
                    proc.terminate()
                try:
                    await asyncio.wait_for(proc.wait(), 4)
                except TimeoutError:
                    proc.kill()
                    await proc.wait()
            for log in logs:
                log.close()
            await px_w.close(); await px_e.close()
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
