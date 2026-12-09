"""Start the spool and printer in separate processes and show a lost acknowledgement."""

import asyncio
import json
import subprocess
import sys
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from wire import close, exchange, receive, send


ROOT = Path(__file__).resolve().parent


async def wait_for_request(request, predicate, seconds=4):
    async with asyncio.timeout(seconds):
        while True:
            result = await request()
            if predicate(result):
                return result
            await asyncio.sleep(0.01)


@asynccontextmanager
async def process(script, *args):
    child = await asyncio.create_subprocess_exec(sys.executable, "-B", ROOT / script, *args)
    try:
        yield child
    finally:
        if child.returncode is None:
            child.terminate()
        try:
            await asyncio.wait_for(child.wait(), 4)
        except TimeoutError:
            child.kill()
            await child.wait()


@asynccontextmanager
async def bench(ack_timeout="2"):
    with TemporaryDirectory(prefix="labels-") as tmp:
        directory = Path(tmp)
        spool = directory / "spool.sock"
        printer = directory / "device.sock"
        paper = directory / "paper.ndjson"
        async with AsyncExitStack() as stack:
            device = await stack.enter_async_context(process(
                "printer_fixture.py", "--socket", printer, "--name", "west", "--paper", paper,
            ))
            daemon = await stack.enter_async_context(process(
                "spool.py", "--socket", spool, "--device", printer, "--ack-timeout", ack_timeout,
            ))

            async def health(path, child):
                if child.returncode is not None:
                    raise RuntimeError(f"service {path.name} exited with {child.returncode}")
                try:
                    return await exchange(path, {"op": "health"})
                except OSError:
                    return None

            for path, child in ((printer, device), (spool, daemon)):
                await wait_for_request(lambda: health(path, child), lambda reply: reply and reply["ok"])
            yield spool, printer, paper


@asynccontextmanager
async def client(path):
    reader, writer = await asyncio.open_unix_connection(path)

    async def request(op, **fields):
        async with asyncio.timeout(3):
            await send(writer, {"op": op, **fields})
            reply = await receive(reader)
            if reply is None:
                raise EOFError("service closed the client connection")
            return reply

    try:
        yield request
    finally:
        await close(writer)


def read_paper(path):
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


class DualBench:
    """Two printer fixtures and one dual-device spool, with process control."""

    def __init__(self, tmp, ack_timeout="0.6", paper_state=None, raster=None,
                 rework_state=None, table=False):
        self.tmp = Path(tmp)
        self.spool_path = self.tmp / "spool.sock"
        self.specs = {
            "west": (self.tmp / "west.sock", self.tmp / "west.ndjson"),
            "east": (self.tmp / "east.sock", self.tmp / "east.ndjson"),
        }
        self.ack_timeout = ack_timeout
        # None keeps the original protocol (no handover). True uses a
        # paper-state directory inside the bench tmp; a path uses that dir.
        if paper_state is True:
            self.paper_state = self.tmp / "paper-state"
        elif paper_state is None:
            self.paper_state = None
        else:
            self.paper_state = Path(paper_state)
        # None keeps rework disabled. True uses <tmp>/rework-state; a path
        # names the durable rework directory (reused across spool restarts).
        if rework_state is True:
            self.rework_state = self.tmp / "rework-state"
        elif rework_state is None:
            self.rework_state = None
        else:
            self.rework_state = Path(rework_state)
        # Optional per-printer raster head limits:
        # {"west": (width_dots, black_dots), "east": (...)}; omitted
        # printers stay text-only.
        self.raster = dict(raster or {})
        # True enables the shared outfeed table: one table fixture process,
        # each printer pointed at it with --table-socket.
        self.table = table
        if table:
            self.table_socket = self.tmp / "table.sock"
        else:
            self.table_socket = None
        self.children = {}
        self.daemon = None
        self._spool_log_handles = []
        for socket_path, paper_path in self.specs.values():
            paper_path.touch(exist_ok=True)

    def config(self):
        return [
            {"printer": name, "socket": str(socket_path), "paper": str(paper_path)}
            for name, (socket_path, paper_path) in self.specs.items()
        ]

    async def _wait_ready(self, path, child, log=None, seconds=6):
        async with asyncio.timeout(seconds):
            while True:
                if child.returncode is not None:
                    detail = log.read_text() if log and log.exists() else ""
                    raise RuntimeError(
                        f"service {path.name} exited with {child.returncode}\n{detail}")
                try:
                    reply = await exchange(path, {"op": "health"})
                except OSError:
                    await asyncio.sleep(0.02)
                    continue
                if reply and reply.get("ok"):
                    return reply
                await asyncio.sleep(0.02)

    async def start_printer(self, name):
        socket_path, paper_path = self.specs[name]
        log = self.tmp / f"{name}.log"
        handle = open(log, "wb")
        self._logs = getattr(self, "_logs", {})
        self._logs[name] = handle
        command = [
            sys.executable, "-B", ROOT / "printer_fixture.py",
            "--socket", socket_path, "--name", name, "--paper", paper_path,
        ]
        if name in self.raster:
            width, black = self.raster[name]
            command += ["--raster-width", str(width),
                        "--raster-black", str(black)]
        if self.table_socket is not None:
            command += ["--table-socket", str(self.table_socket)]
        self.children[name] = await asyncio.create_subprocess_exec(
            *command, cwd=ROOT, stdout=handle, stderr=subprocess.STDOUT,
        )
        await self._wait_ready(socket_path, self.children[name], log)

    async def start_table(self):
        self.table_daemon = await asyncio.create_subprocess_exec(
            sys.executable, "-B", ROOT / "table_fixture.py",
            "--socket", str(self.table_socket),
            cwd=ROOT,
        )
        await self._wait_ready(self.table_socket, self.table_daemon)

    async def stop_printer(self, name):
        child = self.children.pop(name)
        child.terminate()
        await asyncio.wait_for(child.wait(), 4)

    async def start_spool(self):
        config_path = self.tmp / "devices.json"
        config_path.write_text(json.dumps(self.config()), encoding="utf-8")
        self.spool_log = self.tmp / "spool.log"
        self._spool_log_handle = open(self.spool_log, "wb")
        self._spool_log_handles.append(self._spool_log_handle)
        command = [
            sys.executable, "-B", ROOT / "spool.py",
            "--socket", self.spool_path, "--device", str(self.specs["west"][0]),
            "--devices", config_path, "--ack-timeout", self.ack_timeout,
        ]
        if self.paper_state is not None:
            self.paper_state.mkdir(parents=True, exist_ok=True)
            command += ["--paper-state", str(self.paper_state)]
        if self.rework_state is not None:
            self.rework_state.mkdir(parents=True, exist_ok=True)
            command += ["--rework-state", str(self.rework_state)]
        if self.table_socket is not None:
            command += ["--table-socket", str(self.table_socket)]
        self.daemon = await asyncio.create_subprocess_exec(
            *command, cwd=ROOT,
            stdout=self._spool_log_handle, stderr=subprocess.STDOUT,
        )
        await self._wait_ready(self.spool_path, self.daemon, self.spool_log)

    async def close(self):
        for child in list(self.children.values()):
            child.terminate()
        if getattr(self, "table_daemon", None) is not None:
            self.table_daemon.terminate()
        if self.daemon is not None:
            self.daemon.terminate()
        for child in list(self.children.values()):
            try:
                await asyncio.wait_for(child.wait(), 3)
            except TimeoutError:
                child.kill()
                await child.wait()
        if self.daemon is not None:
            try:
                await asyncio.wait_for(self.daemon.wait(), 3)
            except TimeoutError:
                self.daemon.kill()
                await self.daemon.wait()
        if getattr(self, "table_daemon", None) is not None:
            try:
                await asyncio.wait_for(self.table_daemon.wait(), 3)
            except TimeoutError:
                self.table_daemon.kill()
                await self.table_daemon.wait()
        for handle in getattr(self, "_spool_log_handles", []):
            try:
                handle.close()
            except OSError:
                pass
        for log_handle in getattr(self, "_logs", {}).values():
            log_handle.close()


@asynccontextmanager
async def dual_bench(ack_timeout="0.6", start=("west",), keep=False,
                     paper_state=None, raster=None, rework_state=None,
                     table=False):
    import shutil
    from tempfile import mkdtemp
    tmp = mkdtemp(prefix="dual-labels-")
    bench = DualBench(tmp, ack_timeout, paper_state=paper_state, raster=raster,
                      rework_state=rework_state, table=table)
    try:
        if table:
            await bench.start_table()
        for name in start:
            await bench.start_printer(name)
        await bench.start_spool()
        yield bench
    finally:
        await bench.close()
        if keep:
            print(f"kept bench directory: {tmp}")
        else:
            shutil.rmtree(tmp, ignore_errors=True)


async def scenario():
    async with bench() as (spool, printer, paper), client(spool) as dispatch, client(printer) as device:
        assert await device("fault", job="crate-17", hold="after", drop_ack=True) == {"ok": True}
        assert (await dispatch("submit", job="crate-17", label="CRATE 17 / NORTH"))["state"] == "queued"
        await wait_for_request(lambda: device("observe", job="crate-17"),
                               lambda reply: reply["phase"] == "after_output")
        first = await dispatch("status", job="crate-17")
        second = await dispatch("submit", job="crate-18", label="CRATE 18 / SOUTH")
        assert (first["state"], second["state"]) == ("printing", "queued")
        assert read_paper(paper) == [{"printer": "west", "sheet": 1, "job": "crate-17",
                                     "label": "CRATE 17 / NORTH"}]
        print("while_ack_held crate-17=printing crate-18=queued paper=crate-17")

        assert await device("release", job="crate-17") == {"ok": True}
        result = await wait_for_request(lambda: dispatch("status", job="crate-18"),
                                        lambda reply: reply["state"] == "printed")
        uncertain = await dispatch("status", job="crate-17")
        assert uncertain["state"] == "uncertain" and uncertain["receipt"] is None
        assert result["receipt"] == {"printer": "west", "sheet": 2}
        assert [record["job"] for record in read_paper(paper)] == ["crate-17", "crate-18"]
        print("after_lost_ack crate-17=uncertain crate-18=printed west_sheet=2 paper=crate-17,crate-18")


if __name__ == "__main__":
    asyncio.run(scenario())
