"""Bounded newline-delimited JSON for the local print service."""

import asyncio
import json
import os
import re
import signal
from pathlib import Path


FRAME_LIMIT = 4096
IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,47}\Z")


class ProtocolError(ValueError):
    pass


def identifier(value):
    return isinstance(value, str) and IDENTIFIER.fullmatch(value) is not None


def label(value):
    if not isinstance(value, str) or not 1 <= len(value) <= 128:
        return False
    try:
        return len(value.encode("utf-8")) <= 384 and value.isprintable()
    except UnicodeEncodeError:
        return False


def encode(message):
    return (json.dumps(message, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")


async def receive(reader):
    try:
        line = await reader.readline()
        if not line:
            return None
        if len(line) > FRAME_LIMIT or not line.endswith(b"\n"):
            raise ProtocolError("invalid frame")
        message = json.loads(line.decode("utf-8"))
    except (ValueError, RecursionError) as exc:
        raise ProtocolError("invalid JSON frame") from exc
    if not isinstance(message, dict):
        raise ProtocolError("expected a JSON object")
    return message


async def send(writer, message):
    writer.write(encode(message))
    await writer.drain()


async def close(writer):
    writer.close()
    try:
        await writer.wait_closed()
    except (ConnectionError, BrokenPipeError):
        pass


async def exchange(path, message):
    reader, writer = await asyncio.open_unix_connection(path, limit=FRAME_LIMIT)
    try:
        await send(writer, message)
        return await receive(reader)
    finally:
        await close(writer)


async def serve(path, callback):
    async def session(reader, writer):
        try:
            while True:
                try:
                    message = await receive(reader)
                except ProtocolError:
                    await send(writer, {"ok": False, "error": "bad_frame"})
                    break
                if message is None:
                    break
                reply = await callback(message)
                if reply is None:
                    break
                await send(writer, reply)
        except ConnectionError:
            pass
        finally:
            await close(writer)

    if os.path.lexists(path):
        raise FileExistsError(path)
    server = await asyncio.start_unix_server(session, path, limit=FRAME_LIMIT)
    stopped = asyncio.Event()
    loop = asyncio.get_running_loop()
    signals = (signal.SIGINT, signal.SIGTERM)
    try:
        for signum in signals:
            loop.add_signal_handler(signum, stopped.set)
        async with server:
            await stopped.wait()
    finally:
        for signum in signals:
            loop.remove_signal_handler(signum)
        Path(path).unlink(missing_ok=True)
