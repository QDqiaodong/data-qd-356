"""Start the spool and printer in separate processes and show a lost acknowledgement."""

import asyncio
import json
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
