"""Carry independent Unix socket streams over one foreground Slurm step."""

from __future__ import annotations

import asyncio
import contextlib
import fcntl
import itertools
import os
import stat
import struct
import sys
from pathlib import Path

HEADER = struct.Struct("!II")
CHUNK = 32768
OPEN = CHUNK + 1
MAX_CLIENTS = 16
READY = b"pazuzu-relay-v1\n"


class Relay:
    """A new link starts empty. EOF closes all channels without replay."""

    def __init__(self, link, target=None):
        self.link = link
        self.target = target
        self.channels = {}
        self.ids = itertools.count(1)
        self.tasks = set()

    async def send(self, channel, data=b"", *, opening=False):
        self.link.write(HEADER.pack(channel, OPEN if opening else len(data)) + data)
        await self.link.drain()

    def add(self, channel, reader, writer):
        self.channels[channel] = writer
        task = asyncio.create_task(self.pump(channel, reader))
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    async def pump(self, channel, reader):
        try:
            if self.target is None:
                await self.send(channel, opening=True)
            while data := await reader.read(CHUNK):
                if channel not in self.channels:
                    break
                await self.send(channel, data)
        except ConnectionError:
            pass
        finally:
            if self.close(channel):
                with contextlib.suppress(ConnectionError):
                    await self.send(channel)

    def close(self, channel):
        writer = self.channels.pop(channel, None)
        if writer is not None:
            writer.close()
            return True
        return False

    def accept(self, reader, writer):
        if len(self.channels) >= MAX_CLIENTS or self.link.is_closing():
            writer.close()
            return
        self.add(next(self.ids), reader, writer)

    async def receive(self, reader):
        try:
            while True:
                header = await reader.readexactly(HEADER.size)
                channel, size = HEADER.unpack(header)
                if size > OPEN or not channel:
                    raise ValueError("Invalid relay header.")
                if size == OPEN:
                    if not self.target or channel in self.channels:
                        raise ValueError("Unexpected relay stream.")
                    if len(self.channels) >= MAX_CLIENTS:
                        await self.send(channel)
                        continue
                    self.add(channel, *await asyncio.open_unix_connection(self.target))
                elif size == 0:
                    self.close(channel)
                else:
                    data = await reader.readexactly(size)
                    if writer := self.channels.get(channel):
                        try:
                            writer.write(data)
                            await asyncio.wait_for(writer.drain(), 10)
                        except (ConnectionError, asyncio.TimeoutError):  # noqa: UP041 (Python 3.10)
                            self.close(channel)
                            await self.send(channel)
        except asyncio.IncompleteReadError:
            pass
        finally:
            self.link.close()
            for channel in list(self.channels):
                self.close(channel)
            for task in self.tasks:
                task.cancel()
            await asyncio.gather(*self.tasks, return_exceptions=True)


async def worker(target):
    loop = asyncio.get_running_loop()
    reader = asyncio.StreamReader()
    await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin.buffer)
    transport, protocol = await loop.connect_write_pipe(
        asyncio.streams.FlowControlMixin, sys.stdout.buffer
    )
    writer = asyncio.StreamWriter(transport, protocol, None, loop)
    _, probe = await asyncio.open_unix_connection(target)
    probe.close()
    await probe.wait_closed()
    writer.write(READY)
    await writer.drain()
    await Relay(writer, target).receive(reader)


async def watch_stdin():
    """The SSH client's input pipe leases the service."""
    done = asyncio.Event()
    loop = asyncio.get_running_loop()
    loop.add_reader(0, done.set)
    try:
        await done.wait()
    finally:
        loop.remove_reader(0)


async def serve(endpoint, command):
    proc = await asyncio.create_subprocess_exec(
        *command, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
    )
    try:
        if await asyncio.wait_for(proc.stdout.readline(), 45) != READY:
            raise RuntimeError("The worker relay did not start.")
        relay = Relay(proc.stdin)
        server = await asyncio.start_unix_server(relay.accept, path=endpoint)
        async with server:
            print("ready", flush=True)
            tasks = [asyncio.create_task(relay.receive(proc.stdout)),
                     asyncio.create_task(watch_stdin())]
            try:
                done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for task in done:
                    task.result()
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        proc.stdin.close()
        if proc.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                proc.terminate()
        await proc.wait()


def main():
    os.umask(0o077)
    if sys.argv[1] == "worker":
        asyncio.run(worker(sys.argv[2]))
        return
    root = Path(f"/tmp/pazuzu-{os.getuid()}")
    root.mkdir(mode=0o700, exist_ok=True)
    info = root.lstat()
    if info.st_uid != os.getuid() or info.st_mode != stat.S_IFDIR | 0o700:
        raise PermissionError("The relay needs a private socket directory.")
    with (root / "relay.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        endpoint = root / "codex.sock"
        endpoint.unlink(missing_ok=True)
        try:
            asyncio.run(serve(endpoint, sys.argv[2:]))
        finally:
            endpoint.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
