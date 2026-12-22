from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from pazuzu.client import PazuzuClient
from pazuzu.errors import CommandTimedOut, PazuzuError, UncertainExecution
from pazuzu.process import ProcessResult, run_process
from pazuzu.ssh import OpenSshSupervisor, SshSettings
from pazuzu.warm import PREPARE, stop_after


class PipeTests(unittest.IsolatedAsyncioTestCase):
    async def test_deadline_does_not_wait_for_an_inherited_pipe(self):
        # Stand in for a master in a separate group that keeps the pipes open.
        child = (
            "import subprocess, time; "
            "subprocess.Popen(['/bin/sleep', '2'], start_new_session=True); "
            "time.sleep(10)"
        )
        async with asyncio.timeout(1):
            with self.assertRaises(TimeoutError):
                await run_process(
                    [sys.executable, "-c", child], stdin=b"x" * 1048576,
                    timeout=0.15, output_limit=128,
                )


class StopTests(unittest.TestCase):
    """Run the remote text in a local Bash. Stubs stand in for GNU ``timeout``."""

    def run_guarded(self, command, timeout_stub=None, stdin=b""):
        with tempfile.TemporaryDirectory() as folder:
            if timeout_stub:
                stub = Path(folder) / "timeout"
                stub.write_text("#!/bin/sh\n" + timeout_stub)
                stub.chmod(0o755)
            tools = f"{folder}:/usr/bin:/bin" if timeout_stub else folder
            started = time.monotonic()
            done = subprocess.run(
                ["/bin/bash", "-c", "--", stop_after(command, 0.1)], input=stdin,
                capture_output=True, start_new_session=True, timeout=20,
                env={"PATH": tools}, check=False,
            )
            return done, time.monotonic() - started

    def test_an_expired_command_and_its_children_are_stopped(self):
        expire = "/bin/sleep 0.3; exit 124"
        for command in ("/bin/sleep 10", "/bin/sleep 10 & wait", "/bin/sleep 10 | /bin/cat"):
            done, seconds = self.run_guarded(command, expire)
            self.assertEqual(-signal.SIGTERM, done.returncode)
            self.assertLess(seconds, 2)
        done, seconds = self.run_guarded("trap '' TERM; /bin/sleep 10; /bin/sleep 10", expire)
        self.assertEqual(-signal.SIGKILL, done.returncode)
        self.assertLess(seconds, 8)

    def test_a_command_is_untouched_by_a_missing_or_failing_watchdog(self):
        # 127: no such tool. 1: a tail without --pid. 137: something killed the watchdog.
        for stub in (None, "exit 1", "exit 137", "exit 0"):
            done, _ = self.run_guarded(
                'read -r line; echo "$line"; wait; /bin/sleep 0.2; exit 3', stub, b"input\n"
            )
            self.assertEqual((3, b"input\n", b""), (done.returncode, done.stdout, done.stderr))

    def test_a_running_watchdog_does_not_hold_the_channel_or_a_bare_wait(self):
        done, seconds = self.run_guarded("wait; echo done", "/bin/sleep 3; exit 0")
        self.assertEqual((0, b"done\n"), (done.returncode, done.stdout))
        self.assertLess(seconds, 2)


class WarmTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        control = Path(temp.name) / "test.ctl"
        control.touch()
        settings = SshSettings("local", control, max_sessions=4, warm_sessions=2)
        self.s = OpenSshSupervisor(settings)
        self.pool = self.s._warm
        self.patch = mock.patch.object(
            self.s.transport, "session_argv", side_effect=lambda cmd: ["/bin/bash", "-c", cmd]
        )
        self.argv = self.patch.start()
        self.addCleanup(self.patch.stop)
        self.addAsyncCleanup(self.s.detach)
        self.s._generation = 1
        self.s._record_connected()

    async def ready(self, n=2):
        async with asyncio.timeout(3):
            while len(self.pool.ready) != n:
                await asyncio.sleep(0.01)

    async def test_each_channel_serves_one_command_without_a_local_or_remote_probe(self):
        await self.ready()
        with (
            mock.patch.object(self.s.transport, "master_alive") as check,
            mock.patch.object(self.s.transport, "probe") as probe,
        ):
            results = await asyncio.gather(
                self.s.execute("printf '%s' \"$$\""), self.s.execute("printf '%s' \"$$\"")
            )
            check.assert_not_awaited()
            probe.assert_not_awaited()
        self.assertNotEqual(results[0].stdout, results[1].stdout)
        self.assertEqual(2, (await self.s.health())["warm_hits"])
        await self.ready()
        self.assertEqual(4, self.argv.call_count)

    async def test_completed_reservations_do_not_delay_refill(self):
        await self.pool.clear()
        with self.pool.slots.acquire(timeout=0), self.pool.slots.acquire(timeout=0):
            self.pool.fill()
            await asyncio.sleep(0)
            self.assertTrue(all(task.done() for task in self.pool.tasks.values()))
        self.pool.fill()
        await self.ready()

    async def test_multiline_command_and_binary_stdin(self):
        await self.ready()
        payload = bytes(range(256)) * 1024
        channel = self.pool.take()
        result = await channel.run(
            "  printf 'a\\nb' >&2\ncat\nexit 17\n", payload, 3, len(payload)
        )
        self.assertEqual(ProcessResult(17, payload, b"a\nb", False, False), result)

    async def test_both_streams_remain_bounded(self):
        await self.ready()
        result = await self.pool.take().run("printf abcd; printf 12345 >&2", b"", 2, 3)
        self.assertEqual(ProcessResult(0, b"abc", b"123", True, True), result)

    async def test_timeout_and_cancellation_release_their_slots(self):
        await self.ready()
        with self.assertRaises(CommandTimedOut):
            await self.s.execute("sleep 10", timeout=0.15)
        task = asyncio.create_task(self.s.execute("sleep 10"))
        await asyncio.sleep(0.05)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        await self.pool.clear()
        self.assertEqual(0, self.s._slots.active)
        with (
            self.pool.slots.acquire(timeout=0),
            self.pool.slots.acquire(timeout=0),
            self.pool.slots.acquire(timeout=0),
        ):
            pass

    async def test_unconfirmed_command_never_falls_back(self):
        await self.ready()
        channel = next(iter(self.pool.ready.values()))
        with (
            mock.patch("pazuzu.warm.finish_process", return_value=ProcessResult(
                255, b"", b"lost", False, False
            )),
            mock.patch.object(self.s.transport, "session", return_value=ProcessResult(
                0, b"", b"", False, False
            )) as ordinary,
        ):
            try:
                with self.assertRaises(UncertainExecution):
                    await self.s.execute("echo once")
                # Only the health probe may run after the lost command.
                self.assertEqual(["true"], [call.args[0] for call in ordinary.await_args_list])
            finally:
                channel.process.stdin.close()
                await channel.process.wait()

    async def test_unconfirmed_read_is_replayed_once_on_an_ordinary_channel(self):
        await self.ready()
        channel = next(iter(self.pool.ready.values()))

        async def session(command, **_):
            return ProcessResult(0, b"" if command == "true" else b"value", b"", False, False)

        with (
            mock.patch("pazuzu.warm.finish_process", return_value=ProcessResult(
                255, b"", b"lost", False, False
            )),
            mock.patch.object(self.s.transport, "session", side_effect=session) as ordinary,
            mock.patch.object(self.s.transport, "master_alive", return_value=True),
        ):
            try:
                result = await self.s.execute("cat value", retry_safe=True)
            finally:
                channel.process.stdin.close()
                await channel.process.wait()
        self.assertEqual(("value", True), (result.stdout, result.replayed))
        # Bash was confirmed, so the read carries its deadline to the host.
        replays = [call.args[0] for call in ordinary.await_args_list if "cat value" in call.args[0]]
        self.assertEqual([stop_after("cat value", 120.0)], replays)

    async def test_only_an_idempotent_command_on_a_bash_host_is_stopped_remotely(self):
        await self.ready()
        sent = []

        async def run(command, *_, **__):
            sent.append(command)
            return ProcessResult(0, b"", b"", False, False), 1

        with mock.patch.object(self.s, "_run_session", side_effect=run):
            await self.s.execute("sbatch job.sh", timeout=9)
            await self.s.execute("ls", timeout=9, retry_safe=True)
            self.pool.bash = False
            await self.s.execute("ls", timeout=9, retry_safe=True)
        self.assertEqual(["sbatch job.sh", stop_after("ls", 9), "ls"], sent)

    async def test_refused_greeting_does_not_block_an_ordinary_command(self):
        await self.pool.clear()
        self.argv.side_effect = lambda cmd: ["/bin/bash", "-c", "exit 125"]
        self.pool.fill()
        await asyncio.gather(*self.pool.tasks.values())
        self.assertGreater(self.pool.failures, 0)
        with (
            mock.patch.object(self.s.transport, "master_alive", return_value=True),
            mock.patch.object(self.s.transport, "session",
                              return_value=ProcessResult(0, b"ok", b"", False, False)),
        ):
            self.assertEqual("ok", (await self.s.execute("echo ok")).stdout)

    async def test_expiry_and_pressure_leave_capacity_for_ordinary_work(self):
        await self.pool.clear()
        self.pool.fill()
        self.pool.yield_capacity()
        await asyncio.sleep(0.02)
        self.assertFalse(self.pool.tasks)
        with self.pool.slots.acquire(timeout=0):
            self.pool.fill()
            await self.ready(1)
            with self.pool.slots.acquire(timeout=0):
                async with self.s._slots.hold(2):
                    self.assertFalse(self.pool.ready)
        await self.pool.clear()
        with mock.patch("pazuzu.warm.IDLE_SECONDS", 0):
            self.pool.fill()
            await asyncio.gather(*self.pool.tasks.values())
            self.assertFalse(self.pool.ready)

    async def test_detach_discards_spares(self):
        await self.ready()
        pids = [channel.process.pid for channel in self.pool.ready.values()]
        await self.s.detach()
        for pid in pids:
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)

    async def test_batch_quotes_commands_and_stops_on_error(self):
        await self.ready()
        client = PazuzuClient()
        with mock.patch.object(client, "run", side_effect=self.s.execute) as run:
            result = await client.batch(["export X_TEST=bad", "printf '%s' \"${X_TEST:-ok}\"",
                                         "exit 7", "echo wrong"])
            self.assertEqual("ok", result.stdout)
            self.assertEqual(7, result.exit_code)
            run.assert_awaited_once()
            for invalid in ([], [""], "cmd", ["a\0b"], ["a"] * 33):
                with self.assertRaises(ValueError):
                    await client.batch(invalid)

    async def test_status_uses_one_channel_and_only_queries_accounting_when_needed(self):
        client = PazuzuClient()
        for queue, accounting, expected in (
            ("echo '12|RUNNING|1|2|gpu'", "exit 9", "RUNNING"),
            ("return 1", "echo '12|COMPLETED|1|0:0'", "COMPLETED"),
            ("return 0", "return 0", "UNKNOWN"),
            ("return 1", "return 0", "squeue failed"),
            ("return 0", "return 1", "sacct failed"),
        ):
            await self.ready()

            functions = f"squeue() {{ {queue}; }}; sacct() {{ {accounting}; }}; "

            async def local(cmd, timeout, functions=functions):
                return await self.s.execute(functions + cmd, timeout=timeout)

            with mock.patch.object(client, "read", side_effect=local) as read:
                if "failed" in expected:
                    with self.assertRaisesRegex(PazuzuError, expected):
                        await client.slurm_status("12")
                else:
                    self.assertEqual(expected, (await client.slurm_status("12")).state)
                read.assert_awaited_once()

    async def test_partial_frame_does_not_run(self):
        process = await asyncio.create_subprocess_exec(
            "/bin/bash", "-c", PREPARE, stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
        )
        stdout, _ = await process.communicate(b"echo wrong")
        self.assertNotIn(b"wrong", stdout)
        self.assertNotEqual(0, process.returncode)
