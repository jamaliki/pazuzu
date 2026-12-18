import asyncio
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from pazuzu import codex_service, relay


class RelayTests(unittest.IsolatedAsyncioTestCase):
    async def test_service_lifetime(self):
        async def echo(reader, writer):
            try:
                while data := await reader.read(4096):
                    writer.write(data)
                    await writer.drain()
            finally:
                writer.close()

        with tempfile.TemporaryDirectory(dir="/tmp") as tmp:
            target = Path(tmp) / "server"
            endpoint = Path(tmp) / "relay"
            async with asyncio.timeout(10), await asyncio.start_unix_server(echo, path=target):
                service = await asyncio.create_subprocess_exec(
                    sys.executable, "-c",
                    "import asyncio,sys; from pazuzu.relay import serve; "
                    "asyncio.run(serve(sys.argv[1],sys.argv[2:]))",
                    str(endpoint), sys.executable, relay.__file__, "worker", str(target),
                    stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                )
                try:
                    self.assertEqual(await service.stdout.readline(), b"ready\n")
                    for value in (b"first", b"second"):
                        reader, writer = await asyncio.open_unix_connection(endpoint)
                        writer.write(value)
                        await writer.drain()
                        self.assertEqual(await reader.readexactly(len(value)), value)
                        writer.close()
                        await writer.wait_closed()
                finally:
                    service.stdin.close()
                    self.assertEqual(await service.wait(), 0)

    async def test_recover_then_stop_at_job_end(self):
        attempt = AsyncMock(side_effect=[ConnectionError("dropped"), True, False])
        with patch.object(codex_service, "attempt", attempt), patch("asyncio.sleep", AsyncMock()):
            self.assertEqual(await codex_service.supervise(None, "123", "/uv/python"), 0)
        self.assertEqual(attempt.await_count, 3)
        self.assertEqual({call.args[1] for call in attempt.await_args_list}, {"123"})

    async def test_no_retarget(self):
        with patch.object(codex_service, "allocation", AsyncMock(return_value={"job_id": "2"})):
            self.assertFalse(await codex_service.attempt(None, "1", "/uv/python"))

    async def test_reconnect_without_replay(self):
        received = bytearray()

        async def echo(reader, writer):
            try:
                while data := await reader.read(8192):
                    received.extend(data)
                    writer.write(data)
                    await writer.drain()
            finally:
                writer.close()

        async def connect():
            proc = await asyncio.create_subprocess_exec(
                sys.executable, relay.__file__, "worker", str(target),
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            )
            self.assertEqual(await proc.stdout.readline(), relay.READY)
            link = relay.Relay(proc.stdin)
            task = asyncio.create_task(link.receive(proc.stdout))
            server = await asyncio.start_unix_server(link.accept, path=endpoint)
            return proc, task, server

        async def exchange(data):
            reader, writer = await asyncio.open_unix_connection(endpoint)
            writer.write(data)
            await writer.drain()
            self.assertEqual(await reader.readexactly(len(data)), data)
            return reader, writer

        with tempfile.TemporaryDirectory(dir="/tmp") as tmp:
            target = Path(tmp) / "target"
            endpoint = Path(tmp) / "relay"
            async with asyncio.timeout(10), await asyncio.start_unix_server(echo, path=target):
                proc, task, server = await connect()
                first = os.urandom(256000)
                async with server:
                    clients = await asyncio.gather(exchange(first), exchange(b"second"))
                    proc.kill()
                    await proc.wait()
                    await task
                    for reader, writer in clients:
                        self.assertEqual(await reader.read(), b"")
                        writer.close()
                self.assertEqual(len(received), len(first) + 6)
                proc, task, server = await connect()
                async with server:
                    _, writer = await exchange(b"next")
                    writer.close()
                    proc.stdin.close()
                    await proc.wait()
                    await task
                self.assertEqual(received[len(first) + 6:], b"next")
