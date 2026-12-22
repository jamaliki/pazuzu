from __future__ import annotations

import asyncio
import contextlib
import io
import json
import os
import re
import shlex
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from pazuzu.cli import _parser
from pazuzu.errors import (
    CommandNotStarted,
    CommandTimedOut,
    ConnectionUnavailable,
    UncertainExecution,
)
from pazuzu.lease import SessionBudget, SessionLeasePool
from pazuzu.process import ProcessResult
from pazuzu.ssh import OpenSshSupervisor, SshSettings, classify_connection_failure
from pazuzu.transfer import rsync_argv
from pazuzu.transport import (
    OpenSshTransport,
    SshAttachment,
    _spawn_master,
    bridge_control_argv,
    bridge_session_argv,
)

# A probe that OpenSSH reports as failed, with the master still running.
MASTER_FAILED = ProcessResult(
    255, b"", b"mux_client_request_session: read from master failed\n", False, False
)
# One gateway log line: a UTC timestamp, the event, and JSON-valued fields.
LOG_LINE = re.compile(r'(\S+\+00:00) pazuzu gateway: (\w+)((?: \w+=(?:"(?:[^"\\]|\\.)*"|[^ "]+))+)')
LOG_FIELD = re.compile(r'(\w+)=("(?:[^"\\]|\\.)*"|[^ "]+)')


class SupervisorTests(unittest.IsolatedAsyncioTestCase):
    def test_default_session_budget_leaves_headroom_for_shells(self) -> None:
        settings = SshSettings(host="test-host", control_path=Path("/tmp/pazuzu.ctl"))
        arguments = _parser().parse_args(["serve", "--host", "test-host"])
        install = _parser().parse_args(["service", "install", "--host", "test-host"])

        self.assertEqual(8, settings.max_sessions)
        self.assertEqual(settings.max_sessions, arguments.max_sessions)
        self.assertEqual(settings.max_sessions, install.max_sessions)

    def test_bridges_cannot_take_the_last_operation_or_probe_slot(self) -> None:
        budget = SessionBudget(self.root / "ssh.ctl", 6)
        bridges = [budget.bridges().acquire(timeout=0.1) for _ in range(4)]
        try:
            with self.assertRaises(TimeoutError):
                budget.bridges().acquire(timeout=0.05)
            operation = budget.operations().acquire(timeout=0.1)
            probe = budget.probes().acquire(timeout=0.1)
            with self.assertRaises(TimeoutError):
                budget.operations().acquire(timeout=0.05)
            operation.release()
            probe.release()
        finally:
            for lease in bridges:
                lease.release()

    def test_a_bridge_with_another_budget_cannot_take_the_probe_slot(self) -> None:
        gateway = SessionBudget(self.root / "ssh.ctl", 6)
        operations = [gateway.operations().acquire(timeout=0.1) for _ in range(5)]
        bridge = SessionBudget(self.root / "ssh.ctl", 8).bridges().acquire(timeout=0.1)
        try:
            gateway.probes().acquire(timeout=0.1).release()
        finally:
            bridge.release()
            for lease in operations:
                lease.release()

    def test_bridges_divide_the_budget_the_gateway_published(self) -> None:
        control = self.root / "ssh.ctl"
        self.assertEqual(8, SessionBudget.published(control, 8).max_sessions)
        SessionBudget(control, 5).publish()
        self.assertEqual(5, SessionBudget.published(control, 8).max_sessions)
        (SessionBudget(control, 5).directory / "max-sessions").write_text("1\n")
        self.assertEqual(8, SessionBudget.published(control, 8).max_sessions)

    def test_bridges_need_room_beside_operations_and_probes(self) -> None:
        with self.assertRaisesRegex(ValueError, "at least 3"):
            SessionBudget(self.root / "ssh.ctl", 2).bridges()
        with self.assertRaisesRegex(ValueError, "between 2 and 64"):
            OpenSshSupervisor(
                SshSettings(host="test-host", control_path=self.root / "ssh.ctl", max_sessions=1)
            )

    def test_session_lease_is_released_by_a_crashed_process(self) -> None:
        directory = self.root / "sessions"
        marker = self.root / "acquired"
        child = subprocess.Popen(
            [
                sys.executable,
                "-c",
                (
                    "import pathlib, sys, time; "
                    "from pazuzu.lease import SessionLeasePool; "
                    "lease=SessionLeasePool(pathlib.Path(sys.argv[1]), 1).acquire(); "
                    "pathlib.Path(sys.argv[2]).touch(); time.sleep(60)"
                ),
                str(directory),
                str(marker),
            ]
        )
        try:
            for _ in range(100):
                if marker.exists():
                    break
                time.sleep(0.01)
            self.assertTrue(marker.exists())
            child.kill()
            child.wait(timeout=2)
            lease = SessionLeasePool(directory, 1).acquire(timeout=0.5)
            lease.release()
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()

    def test_scaleft_login_waits_are_authentication_required(self) -> None:
        for message in ("Waiting on browser...", "Waiting on existing Login process..."):
            with self.subTest(message=message):
                self.assertEqual(
                    "authentication_required",
                    classify_connection_failure(f"{message}\nConnection timed out during banner exchange"),
                )

    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.state_path = self.root / "state.json"
        self.fake_ssh = Path(__file__).with_name("fake_ssh.py")
        self.environment = mock.patch.dict(
            os.environ, {"PAZUZU_FAKE_SSH_STATE": str(self.state_path)}
        )
        self.environment.start()
        self.stderr_patch = mock.patch("sys.stderr", new_callable=io.StringIO)
        self.stderr = self.stderr_patch.start()

    async def asyncTearDown(self) -> None:
        self.stderr_patch.stop()
        self.environment.stop()
        self.temporary.cleanup()

    def supervisor(self, **overrides: object) -> OpenSshSupervisor:
        values: dict[str, object] = {
            "host": "test-host",
            "control_path": self.root / "ssh.ctl",
            "ssh_binary": str(self.fake_ssh),
            "connect_timeout": 1.0,
            "probe_timeout": 2.0,
            "probe_interval": 60.0,
            "connection_attempts": 1,
            "max_output_bytes": 32,
        }
        values.update(overrides)
        return OpenSshSupervisor(SshSettings(**values))  # type: ignore[arg-type]

    def update_state(self, **values: object) -> None:
        current = json.loads(self.state_path.read_text()) if self.state_path.exists() else {}
        current.update(values)
        self.state_path.write_text(json.dumps(current))

    def read_state(self) -> dict[str, object]:
        return json.loads(self.state_path.read_text())

    def gateway_log(self) -> list[tuple[str, str, dict[str, object]]]:
        """Parse and clear what the gateway wrote to stderr: (time, event, fields)."""

        entries = []
        for line in self.stderr.getvalue().splitlines():
            # Remote text must not reach the log as raw control characters.
            self.assertTrue(line.isascii() and line.isprintable(), repr(line))
            match = LOG_LINE.fullmatch(line)
            self.assertIsNotNone(match, line)
            at, event, fields = match.groups()
            entries.append(
                (at, event, {key: json.loads(value) for key, value in LOG_FIELD.findall(fields)})
            )
        self.stderr.seek(0)
        self.stderr.truncate()
        return entries

    async def test_executes_with_stdin_and_bounds_output(self) -> None:
        supervisor = self.supervisor()
        try:
            echoed = await supervisor.execute("cat", stdin=b"hello")
            large = await supervisor.execute("large-output")
        finally:
            await supervisor.close()

        self.assertEqual("hello", echoed.stdout)
        self.assertEqual(0, echoed.exit_code)
        self.assertEqual(32, len(large.stdout))
        self.assertTrue(large.stdout_truncated)

    async def test_shell_attachment_repairs_and_reports_the_current_generation(self) -> None:
        supervisor = self.supervisor()
        try:
            first = await supervisor.shell_attachment()
            os.kill(int(self.read_state()["master_pid"]), signal.SIGKILL)
            second = await supervisor.shell_attachment()
        finally:
            await supervisor.close()

        self.assertEqual("test-host", first.host)
        self.assertEqual(self.fake_ssh, Path(first.ssh_binary))
        self.assertEqual(self.root / "ssh.ctl", first.control_path)
        self.assertEqual(1, first.generation)
        self.assertEqual(2, second.generation)
        self.assertEqual(2, self.read_state()["master_starts"])

    async def test_safe_command_repairs_and_replays_once(self) -> None:
        supervisor = self.supervisor()
        try:
            await supervisor.execute("first")
            self.update_state(fail_next=True)
            result = await supervisor.execute("read-only", retry_safe=True)
        finally:
            await supervisor.close()

        self.assertEqual("ran:read-only\n", result.stdout)
        self.assertTrue(result.replayed)
        self.assertEqual(2, result.connection_generation)
        state = self.read_state()
        self.assertEqual(2, state["master_starts"], state.get("events"))

    async def test_a_replay_that_never_starts_still_reports_the_first_attempt(self) -> None:
        supervisor = self.supervisor()
        try:
            await supervisor.execute("first")
            run = supervisor._run_session
            for error in (CommandNotStarted("no session"), ConnectionUnavailable("offline")):
                self.update_state(fail_next=True)
                first = await run("read-only", b"", 5)
                with (
                    mock.patch.object(supervisor, "_run_session", side_effect=[first, error]),
                    self.assertRaises(type(error)) as raised,
                ):
                    await supervisor.execute("read-only", retry_safe=True)
                self.assertTrue(raised.exception.may_have_started)
        finally:
            await supervisor.close()

    async def test_unsafe_command_is_not_replayed_but_connection_recovers(self) -> None:
        supervisor = self.supervisor()
        try:
            await supervisor.execute("first")
            self.update_state(fail_next=True)
            with self.assertRaisesRegex(UncertainExecution, "not replayed"):
                await supervisor.execute("sbatch job.sh")
            recovered = await supervisor.execute("after")
        finally:
            await supervisor.close()

        self.assertEqual("ran:after\n", recovered.stdout)
        self.assertEqual(2, self.read_state()["master_starts"])

    async def test_remote_exit_255_does_not_replace_healthy_master(self) -> None:
        supervisor = self.supervisor()
        try:
            await supervisor.execute("first")
            result = await supervisor.execute("exit-255")
        finally:
            await supervisor.close()

        self.assertEqual(255, result.exit_code)
        self.assertEqual(1, result.connection_generation)
        self.assertEqual(1, self.read_state()["master_starts"])

    def held_sessions(self, supervisor: OpenSshSupervisor):
        """Mock the master so named commands hold their session until released."""

        started: dict[str, asyncio.Event] = {}
        release: dict[str, asyncio.Event] = {}
        order: list[str] = []

        async def session(command: str, *, stdin: bytes = b"", timeout: float) -> ProcessResult:
            del stdin, timeout
            order.append(command)
            started.setdefault(command, asyncio.Event()).set()
            await release.setdefault(command, asyncio.Event()).wait()
            return ProcessResult(0, command.encode(), b"", False, False)

        def gate(command: str) -> tuple[asyncio.Event, asyncio.Event]:
            return (
                started.setdefault(command, asyncio.Event()),
                release.setdefault(command, asyncio.Event()),
            )

        supervisor._state = "connected"
        supervisor._generation = 1
        patches = contextlib.ExitStack()
        patches.enter_context(
            mock.patch.object(
                supervisor.transport, "master_alive", new=mock.AsyncMock(return_value=True)
            )
        )
        patches.enter_context(
            mock.patch.object(supervisor.transport, "session", side_effect=session)
        )
        return patches, gate, order

    async def test_commands_and_probes_run_while_a_transfer_is_in_flight(self) -> None:
        supervisor = self.supervisor()
        bridges = [supervisor.transport.budget.bridges().acquire(timeout=0.1) for _ in range(3)]
        patches, gate, _order = self.held_sessions(supervisor)
        transfer_started = asyncio.Event()
        release_transfer = asyncio.Event()

        async def transfer(*_args: object, **_kwargs: object) -> ProcessResult:
            transfer_started.set()
            await release_transfer.wait()
            return ProcessResult(0, b"", b"", False, False)

        _, release_quick = gate("quick")
        _, release_probe = gate("true")
        release_quick.set()
        release_probe.set()
        try:
            with patches, mock.patch("pazuzu.supervisor.run_transfer", side_effect=transfer):
                copy = asyncio.create_task(
                    supervisor.transfer(
                        "cp", ["--", "local", ":remote"], executable="/usr/bin/scp", timeout=5
                    )
                )
                await transfer_started.wait()
                quick, status = await asyncio.wait_for(
                    asyncio.gather(supervisor.execute("quick"), supervisor.health(probe=True)),
                    1,
                )
                during = await supervisor.health()
                self.assertFalse(copy.done())
                release_transfer.set()
                copied = await asyncio.wait_for(copy, 1)
        finally:
            for lease in bridges:
                lease.release()
            await supervisor.close()

        self.assertEqual("quick", quick.stdout)
        self.assertTrue(status["session_healthy"])
        self.assertEqual(1, during["operations_active"])
        self.assertEqual(0, copied.exit_code)

    async def test_operations_beyond_the_budget_queue_in_arrival_order(self) -> None:
        supervisor = self.supervisor(max_sessions=3)
        patches, gate, order = self.held_sessions(supervisor)
        with patches:
            first_started, release_first = gate("first")
            second_started, release_second = gate("second")
            _, release_third = gate("third")
            _, release_fourth = gate("fourth")
            release_third.set()
            release_fourth.set()
            first = asyncio.create_task(supervisor.execute("first"))
            second = asyncio.create_task(supervisor.execute("second"))
            await asyncio.wait_for(asyncio.gather(first_started.wait(), second_started.wait()), 1)
            third = asyncio.create_task(supervisor.execute("third"))
            await asyncio.sleep(0.01)
            fourth = asyncio.create_task(supervisor.execute("fourth"))
            await asyncio.sleep(0.1)
            queued = await supervisor.health()
            self.assertEqual(["first", "second"], order)
            release_first.set()
            release_second.set()
            await asyncio.wait_for(asyncio.gather(first, second, third, fourth), 1)

        self.assertEqual((2, 2), (queued["operations_active"], queued["operations_waiting"]))
        self.assertEqual(["first", "second", "third", "fourth"], order)

    async def test_waiting_for_a_session_is_bounded_and_never_runs_the_command(self) -> None:
        supervisor = self.supervisor(max_sessions=2)
        patches, gate, order = self.held_sessions(supervisor)
        with patches:
            started, release = gate("long")
            long = asyncio.create_task(supervisor.execute("long"))
            await started.wait()
            with self.assertRaisesRegex(CommandTimedOut, "no SSH session became free"):
                await supervisor.execute("queued", timeout=0.1)
            release.set()
            await long
            health = await supervisor.health()

        self.assertEqual(["long"], order)
        self.assertEqual((0, 0), (health["operations_active"], health["operations_waiting"]))

    async def test_queued_operations_start_in_order_while_bridges_hold_slots(self) -> None:
        supervisor = self.supervisor()
        bridges = [supervisor.transport.budget.bridges().acquire(timeout=0.1) for _ in range(6)]
        patches, gate, order = self.held_sessions(supervisor)
        names = ["a", "b", "c", "d", "e"]
        try:
            with patches:
                first_started, release_first = gate("a")
                for name in names[1:]:
                    gate(name)[1].set()
                first = asyncio.create_task(supervisor.execute("a"))
                await first_started.wait()
                queued = []
                for name in names[1:]:
                    queued.append(asyncio.create_task(supervisor.execute(name)))
                    await asyncio.sleep(0.01)
                release_first.set()
                await asyncio.wait_for(asyncio.gather(first, *queued), 5)
        finally:
            for lease in bridges:
                lease.release()

        self.assertEqual(names, order)

    async def test_connection_setup_counts_against_the_deadline(self) -> None:
        supervisor = self.supervisor()
        patches, _gate, order = self.held_sessions(supervisor)

        async def slow_connect(**_kwargs: object) -> int:
            await asyncio.sleep(0.3)
            return 1

        with (
            patches,
            mock.patch.object(supervisor, "_ensure_connected", side_effect=slow_connect),
            self.assertRaisesRegex(CommandTimedOut, "before the command could start"),
        ):
            await supervisor.execute("late", timeout=0.3)

        self.assertEqual([], order)

    async def test_command_deadline_does_not_cancel_sign_in(self) -> None:
        supervisor = self.supervisor()
        started, release = asyncio.Event(), asyncio.Event()

        async def sign_in() -> None:
            started.set()
            await release.wait()

        with (
            mock.patch.object(supervisor.transport, "start_master", side_effect=sign_in) as start,
            mock.patch.object(supervisor.transport, "session") as session,
        ):
            login = asyncio.create_task(supervisor.reconnect(force=True))
            try:
                await asyncio.wait_for(started.wait(), 1)
                with self.assertRaisesRegex(CommandTimedOut, "before the command could start"):
                    await asyncio.wait_for(supervisor.execute("late", timeout=0.1), 1)
                self.assertFalse(login.done())
                self.assertEqual(0, (await supervisor.health())["operations_active"])
            finally:
                release.set()
                self.assertEqual(1, (await login)["generation"])
            start.assert_awaited_once()
            session.assert_not_awaited()

    async def test_reconnect_and_attachment_use_the_startup_probe_once(self) -> None:
        for operation in ("reconnect", "connection_attachment"):
            with self.subTest(operation=operation):
                self.update_state(events=[])
                supervisor = self.supervisor()
                try:
                    await getattr(supervisor, operation)()
                    await getattr(supervisor, operation)()
                finally:
                    await supervisor.close()
                sessions = [e[1] for e in self.read_state()["events"] if e[0] == "session"]
                self.assertEqual(["true", "true"], sessions)

    async def test_failure_during_repair_does_not_replace_the_new_master(self) -> None:
        started, release = asyncio.Event(), asyncio.Event()

        async def sign_in() -> None:
            started.set()
            await release.wait()

        with self.mocked_master([MASTER_FAILED]) as supervisor:
            supervisor.transport.start_master.side_effect = sign_in
            first = asyncio.create_task(supervisor._check(1))
            await asyncio.wait_for(started.wait(), 1)
            second = asyncio.create_task(supervisor._check(1))
            await asyncio.sleep(0)
            release.set()
            outcomes = await asyncio.wait_for(asyncio.gather(first, second), 1)
            self.assertEqual(["replaced", "replaced"], outcomes)
            supervisor.transport.start_master.assert_awaited_once()
            self.assertEqual(2, supervisor._generation)

    async def test_a_late_check_from_an_old_generation_does_not_probe(self) -> None:
        with self.mocked_master(CommandTimedOut("probe timed out")) as supervisor:
            supervisor._generation = 2
            outcomes = [
                await supervisor._check(2),
                await supervisor._check(1),
                await supervisor._check(2),
            ]
            probes = supervisor.transport.session.await_count

        self.assertEqual(["degraded", "replaced", "degraded"], outcomes)
        self.assertEqual(2, probes)
        self.assertEqual(2, supervisor._generation)

    async def test_a_failed_repair_is_not_repeated_by_concurrent_checks(self) -> None:
        failed = ProcessResult(255, b"", b"mux_client_request_session: master failed", False, False)
        with self.mocked_master([failed]) as supervisor:
            supervisor.transport.start_master.side_effect = ConnectionUnavailable(
                "Permission denied (publickey)"
            )
            outcomes = await asyncio.gather(
                *(supervisor._check(1) for _ in range(5)), return_exceptions=True
            )
            starts = supervisor.transport.start_master.await_count
            health = await supervisor.health()

        self.assertTrue(all(isinstance(item, ConnectionUnavailable) for item in outcomes))
        self.assertEqual(1, starts)
        self.assertEqual(1, health["consecutive_failures"])
        self.assertEqual("authentication_required", health["connection"])

    async def test_failed_probe_repairs_without_waiting_for_running_work(self) -> None:
        supervisor = self.supervisor()
        supervisor._state = "connected"
        supervisor._generation = 1
        command_started = asyncio.Event()
        release_command = asyncio.Event()

        async def session(command: str, *, stdin: bytes = b"", timeout: float) -> ProcessResult:
            del stdin, timeout
            if command == "held-command":
                command_started.set()
                await release_command.wait()
                return ProcessResult(0, b"", b"", False, False)
            return ProcessResult(255, b"", b"mux_client_request_session: master failed", False, False)

        with (
            mock.patch.object(
                supervisor.transport, "master_alive", new=mock.AsyncMock(return_value=True)
            ),
            mock.patch.object(supervisor.transport, "session", side_effect=session),
            mock.patch.object(supervisor.transport, "stop_master", new=mock.AsyncMock()),
            mock.patch.object(supervisor.transport, "start_master", new=mock.AsyncMock()),
        ):
            command = asyncio.create_task(supervisor.execute("held-command"))
            await command_started.wait()
            replaced = await asyncio.wait_for(supervisor._repair_if_broken(1), 1)
            self.assertFalse(command.done())
            release_command.set()
            await asyncio.wait_for(command, 1)

        self.assertTrue(replaced)
        self.assertEqual(2, supervisor._generation)

    async def test_concurrent_checks_share_one_probe(self) -> None:
        supervisor = self.supervisor()
        patches, gate, order = self.held_sessions(supervisor)
        with patches:
            started, release = gate("true")
            checks = [asyncio.create_task(supervisor._check(1)) for _ in range(3)]
            health = asyncio.create_task(supervisor.health(probe=True))
            await started.wait()
            await asyncio.sleep(0.05)
            release.set()
            outcomes = await asyncio.wait_for(asyncio.gather(*checks), 1)
            status = await asyncio.wait_for(health, 1)

        self.assertEqual(["healthy"] * 3, outcomes)
        self.assertTrue(status["session_healthy"])
        self.assertEqual(["true"], order)

    @contextlib.contextmanager
    def mocked_master(self, session, alive=True):
        supervisor = self.supervisor()
        supervisor._state = "connected"
        supervisor._generation = 1
        check = (
            mock.AsyncMock(side_effect=alive)
            if isinstance(alive, list)
            else mock.AsyncMock(return_value=alive)
        )
        with (
            mock.patch.object(supervisor.transport, "master_alive", new=check),
            mock.patch.object(
                supervisor.transport, "session", new=mock.AsyncMock(side_effect=session)
            ),
            mock.patch.object(supervisor.transport, "stop_master", new=mock.AsyncMock()),
            mock.patch.object(supervisor.transport, "start_master", new=mock.AsyncMock()),
        ):
            yield supervisor

    @contextlib.asynccontextmanager
    async def transfer_in_flight(self, supervisor: OpenSshSupervisor):
        """Hold one upload open on the supervisor until the block ends."""

        started, release = asyncio.Event(), asyncio.Event()

        async def transfer(*_args: object, **_kwargs: object) -> ProcessResult:
            started.set()
            await release.wait()
            return ProcessResult(0, b"", b"", False, False)

        with mock.patch("pazuzu.supervisor.run_transfer", side_effect=transfer):
            upload = asyncio.create_task(
                supervisor.transfer(
                    "rsync", ["--", "local/", ":remote/"], executable="/usr/bin/rsync", timeout=5
                )
            )
            await started.wait()
            try:
                yield
            finally:
                release.set()
                await asyncio.wait_for(upload, 1)

    async def test_slow_probes_keep_a_live_master_until_consecutive_failures(self) -> None:
        with self.mocked_master(CommandTimedOut("probe timed out")) as supervisor:
            generations, failures = [], []
            for _ in range(3):
                generations.append((await supervisor.connection_attachment()).generation)
                failures.append((await supervisor.health())["probe_failures"])

        self.assertEqual([1, 1, 2], generations)
        self.assertEqual([1, 2, 0], failures)
        self.assertEqual("connected", (await supervisor.health())["connection"])

    async def test_slow_probes_never_replace_a_live_master_during_a_transfer(self) -> None:
        started, release = asyncio.Event(), asyncio.Event()

        async def transfer(*_args: object, **_kwargs: object) -> ProcessResult:
            started.set()
            await release.wait()
            return ProcessResult(0, b"", b"", False, False)

        with (
            self.mocked_master(CommandTimedOut("probe timed out")) as supervisor,
            mock.patch("pazuzu.supervisor.run_transfer", side_effect=transfer),
        ):
            upload = asyncio.create_task(
                supervisor.transfer(
                    "rsync", ["--", "local/", ":remote/"], executable="/usr/bin/rsync", timeout=5
                )
            )
            await started.wait()
            during = [(await supervisor.connection_attachment()).generation for _ in range(5)]
            health = await supervisor.health()
            release.set()
            uploaded = await asyncio.wait_for(upload, 1)
            after = (await supervisor.connection_attachment()).generation

        self.assertEqual([1] * 5, during)
        self.assertEqual(5, health["probe_failures"])
        self.assertEqual(1, health["transfers_active"])
        self.assertEqual(0, uploaded.exit_code)
        # Once the transfer ends, the failures that piled up replace the master.
        self.assertEqual(2, after)

    async def test_a_master_that_stops_answering_during_a_transfer_is_replaced(self) -> None:
        started, release = asyncio.Event(), asyncio.Event()

        async def transfer(*_args: object, **_kwargs: object) -> ProcessResult:
            started.set()
            await release.wait()
            return ProcessResult(0, b"", b"", False, False)

        # The transfer and the check find the master answering; after the slow
        # probe it no longer does.
        answers = [True, True, False, True, True]
        with (
            self.mocked_master(
                CommandTimedOut("probe timed out"), alive=answers
            ) as supervisor,
            mock.patch("pazuzu.supervisor.run_transfer", side_effect=transfer),
        ):
            upload = asyncio.create_task(
                supervisor.transfer(
                    "rsync", ["--", "local/", ":remote/"], executable="/usr/bin/rsync", timeout=5
                )
            )
            await started.wait()
            current = await supervisor.connection_attachment()
            release.set()
            await asyncio.wait_for(upload, 1)

        self.assertEqual(2, current.generation)

    async def test_failed_probes_during_a_transfer_spend_the_probe_budget(self) -> None:
        with self.mocked_master([MASTER_FAILED] * 3) as supervisor:
            async with self.transfer_in_flight(supervisor):
                status = await supervisor.health(probe=True)
                generations = [status["generation"]]
                for _ in range(2):
                    generations.append((await supervisor.connection_attachment()).generation)

        # Kept, but not reported healthy, until the budget runs out.
        self.assertEqual([1, 1, 2], generations)
        self.assertFalse(status["session_healthy"])
        self.assertEqual(("failed", 1), (status["last_probe"], status["transfers_active"]))
        self.assertEqual(
            "mux_client_request_session: read from master failed",
            status["last_probe_detail"]["stderr"],
        )

    async def test_a_good_probe_restores_the_failed_probe_budget(self) -> None:
        ok = ProcessResult(0, b"", b"", False, False)
        failed = MASTER_FAILED
        with self.mocked_master([failed, failed, ok, failed, failed]) as supervisor:
            async with self.transfer_in_flight(supervisor):
                generations = [
                    (await supervisor.connection_attachment()).generation for _ in range(5)
                ]

        self.assertEqual([1] * 5, generations)

    async def test_slow_probes_do_not_restore_the_failed_probe_budget(self) -> None:
        slow = CommandTimedOut("probe timed out")
        failed = MASTER_FAILED
        with self.mocked_master([failed, slow, failed, slow, failed]) as supervisor:
            async with self.transfer_in_flight(supervisor):
                generations = [
                    (await supervisor.connection_attachment()).generation for _ in range(5)
                ]

        self.assertEqual([1, 1, 1, 1, 2], generations)

    async def test_a_failed_probe_on_a_master_that_stopped_answering_is_replaced(self) -> None:
        # The transfer and the attachment find the master answering; after the
        # failed probe it no longer does.
        answers = [True, True, False, True, True]
        with self.mocked_master([MASTER_FAILED], alive=answers) as supervisor:
            async with self.transfer_in_flight(supervisor):
                current = await supervisor.connection_attachment()

        self.assertEqual(2, current.generation)

    async def test_a_master_kept_through_failed_probes_never_replays_a_command(self) -> None:
        commands: list[str] = []

        def session(command: str, **_kwargs: object) -> ProcessResult:
            commands.append(command)
            return MASTER_FAILED

        with self.mocked_master(session) as supervisor:
            async with self.transfer_in_flight(supervisor):
                with self.assertRaisesRegex(UncertainExecution, "not replayed"):
                    await supervisor.execute("sbatch job.sh")
                with self.assertRaisesRegex(ConnectionUnavailable, "after one replay") as lost:
                    await supervisor.execute("squeue --me", retry_safe=True)
        self.assertTrue(lost.exception.may_have_started)

        self.assertEqual(
            ["sbatch job.sh", "true", "squeue --me", "true", "squeue --me", "true"], commands
        )
        self.assertEqual(2, supervisor._generation)

    async def test_a_failed_probe_explains_itself_until_a_probe_succeeds(self) -> None:
        stderr = "debug1: noise\n" + "y" * 400 + " \x1b[2Jread from master failed\r\n\n"
        supervisor = self.supervisor(max_output_bytes=4096)
        try:
            await supervisor.execute("first")
            self.update_state(failing_probes=1, probe_stderr=stderr)
            replaced = await supervisor.connection_attachment()
            after = await supervisor.health()
            cleared = await supervisor.health(probe=True)
        finally:
            await supervisor.close()

        detail = after["last_probe_detail"]
        self.assertEqual(2, replaced.generation)
        # The detail outlives the replacement it caused and names the old master.
        self.assertEqual((1, 255), (detail["generation"], detail["exit_code"]))
        self.assertIsNotNone(detail["at"])
        self.assertIsNotNone(detail["seconds"])
        # Only the last line, bounded, with its control characters neutralised.
        self.assertEqual(300, len(detail["stderr"]))
        self.assertTrue(detail["stderr"].startswith("...yyy"))
        self.assertTrue(detail["stderr"].endswith(" \ufffd[2Jread from master failed"))
        self.assertEqual("ok", cleared["last_probe"])
        self.assertIsNone(cleared["last_probe_detail"])

    async def test_each_failed_probe_and_replacement_writes_one_log_line(self) -> None:
        stderr = "debug1: noise\n" + "y" * 400 + " \x1b[2Jread from master failed\r\n\n"
        supervisor = self.supervisor(max_output_bytes=4096)
        try:
            await supervisor.execute("first")
            started = self.gateway_log()
            self.update_state(failing_probes=1, probe_stderr=stderr)
            await supervisor.connection_attachment()
            detail = (await supervisor.health())["last_probe_detail"]
        finally:
            await supervisor.close()
        (probe_at, probe, probe_fields), (_, replaced, replaced_fields) = self.gateway_log()

        self.assertEqual(["master_replaced"], [event for _, event, _ in started])
        self.assertEqual("no master to adopt", started[0][2]["reason"])
        # The probe line is the status detail, made durable.
        self.assertEqual("probe_failed", probe)
        self.assertEqual(detail["at"], probe_at)
        self.assertEqual({key: detail[key] for key in probe_fields}, probe_fields)
        self.assertEqual({"generation", "seconds", "exit_code", "stderr"}, set(probe_fields))
        self.assertTrue(probe_fields["stderr"].endswith(" \ufffd[2Jread from master failed"))
        self.assertEqual("master_replaced", replaced)
        self.assertEqual(
            {"generation": 2, "old_generation": 1, "attempts": 1, "reason": "failed probe"},
            {key: value for key, value in replaced_fields.items() if key != "seconds"},
        )

    async def test_the_log_says_a_transfer_spent_the_probe_budget(self) -> None:
        with self.mocked_master([MASTER_FAILED] * 3) as supervisor:
            async with self.transfer_in_flight(supervisor):
                for _ in range(3):
                    await supervisor.connection_attachment()

        entries = [(event, fields.get("reason")) for _, event, fields in self.gateway_log()]
        self.assertEqual(
            [("probe_failed", None)] * 3
            + [("master_replaced", "probe budget used up: 3 failed during a transfer")],
            entries,
        )

    async def test_the_log_says_why_a_slow_master_was_replaced(self) -> None:
        with self.mocked_master(CommandTimedOut("probe timed out")) as supervisor:
            for _ in range(3):
                await supervisor.connection_attachment()

        # Slow probes have no line of their own; the replacement names them.
        self.assertEqual(
            [("master_replaced", "probe budget used up: 3 not ok, the last slow")],
            [(event, fields["reason"]) for _, event, fields in self.gateway_log()],
        )

    async def test_a_failed_replacement_logs_its_reason_and_sanitised_error(self) -> None:
        error = ConnectionUnavailable("SSH master exited: banner\n\x1b[2JPermission denied")
        with self.mocked_master([]) as supervisor:
            supervisor.transport.start_master.side_effect = error
            with self.assertRaises(ConnectionUnavailable):
                await supervisor.reconnect(force=True)

        [(_, event, fields)] = self.gateway_log()
        self.assertEqual("master_replace_failed", event)
        self.assertEqual(
            {
                "old_generation": 1,
                "state": "authentication_required",
                "attempts": 1,
                "reason": "forced reconnect",
                "error": "\ufffd[2JPermission denied",
            },
            {key: value for key, value in fields.items() if key != "seconds"},
        )
        # The log never feeds the connection state.
        self.assertEqual(str(error), supervisor._last_error)

    async def test_a_log_that_cannot_be_written_never_breaks_a_replacement(self) -> None:
        self.stderr.close()
        with self.mocked_master([MASTER_FAILED]) as supervisor:
            current = await supervisor.connection_attachment()

        self.assertEqual(2, current.generation)

    async def test_a_slow_user_configuration_delays_only_the_master(self) -> None:
        # ScaleFT's `Match exec "sft resolve ..."` block made every SSH client
        # that reads the user's configuration wait on an HTTPS request first.
        self.update_state(config_seconds=1.0)
        supervisor = self.supervisor(connect_timeout=5.0, probe_timeout=0.5, probe_failures=1)
        try:
            first = await supervisor.execute("first")
            probes = [(await supervisor.health(probe=True))["session_healthy"] for _ in range(3)]
            attachment = await supervisor.connection_attachment()
        finally:
            await supervisor.close()

        self.assertEqual("ran:first\n", first.stdout)
        self.assertEqual([True] * 3, probes)
        self.assertEqual(1, attachment.generation)
        self.assertEqual(1, self.read_state()["master_starts"])
        self.assertEqual(["master"], self.read_state()["config_reads"])

    async def test_a_check_that_runs_out_of_time_keeps_a_running_master(self) -> None:
        supervisor = self.supervisor(control_timeout=0.2, probe_timeout=0.5)
        try:
            await supervisor.execute("first")
            self.update_state(
                stalled_check_pid=self.read_state()["master_pid"],
                slow_probes=1,
                slow_seconds=1.0,
            )
            second = await supervisor.execute("second")
            during = await supervisor.connection_attachment()
            health = await supervisor.health()
        finally:
            await supervisor.close()

        self.assertEqual("ran:second\n", second.stdout)
        self.assertEqual(1, during.generation)
        self.assertEqual(1, health["probe_failures"])
        self.assertEqual(1, self.read_state()["master_starts"])

    async def test_a_check_that_runs_out_of_time_replaces_an_exited_master(self) -> None:
        supervisor = self.supervisor(control_timeout=0.2)
        try:
            await supervisor.execute("first")
            master = int(self.read_state()["master_pid"])
            self.update_state(stalled_check_pid=master)
            os.kill(master, signal.SIGKILL)
            again = await supervisor.execute("again")
        finally:
            await supervisor.close()

        self.assertEqual("ran:again\n", again.stdout)
        self.assertEqual(2, again.connection_generation)
        self.assertEqual(2, self.read_state()["master_starts"])

    async def test_a_master_slow_to_answer_its_clients_is_kept(self) -> None:
        # A starved master answered a client's hello late; with a client-side
        # `ConnectTimeout` that read as a failed session and replaced it.
        supervisor = self.supervisor(probe_timeout=4.0)
        try:
            await supervisor.execute("first")
            self.update_state(hello_seconds=1.5)
            second = await supervisor.execute("second")
            during = await supervisor.connection_attachment()
            health = await supervisor.health()
        finally:
            await supervisor.close()

        self.assertEqual("ran:second\n", second.stdout)
        self.assertEqual(1, during.generation)
        self.assertEqual("ok", health["last_probe"])
        self.assertEqual(1, self.read_state()["master_starts"])

    async def test_only_the_master_bounds_its_connection_attempt(self) -> None:
        settings = SshSettings(host="test-host", control_path=self.root / "ssh.ctl")
        transport = OpenSshTransport(settings)
        settings.control_path.touch()
        attachment = SshAttachment("test-host", "/usr/bin/ssh", settings.control_path, 1)
        ran = mock.AsyncMock(return_value=ProcessResult(0, b"", b"", False, False))
        with mock.patch("pazuzu.transport.run_process", new=ran):
            await transport.session("true", timeout=1)
            await transport.control_check()
        clients = {
            "session": ran.await_args_list[0].args[0],
            "check": ran.await_args_list[1].args[0],
            "rsync": shlex.split(rsync_argv(attachment, ["--", "local/", ":remote/"])[2]),
        }
        for name, argv in clients.items():
            with self.subTest(client=name):
                self.assertFalse(any(item.startswith("ConnectTimeout") for item in argv))
        # Long enough for a sign-in. Pazuzu itself ends a stalled handshake.
        self.assertIn("ConnectTimeout=305", transport._master_argv())

    def test_gateway_clients_of_the_master_skip_the_user_configuration(self) -> None:
        settings = SshSettings(host="test-host", control_path=self.root / "ssh.ctl")
        attachment = SshAttachment("test-host", "/usr/bin/ssh", self.root / "ssh.ctl", 1)
        clients = {
            "forward": bridge_control_argv(
                settings,
                operation="forward",
                listen_host="127.0.0.1",
                listen_port=8000,
                remote_host="127.0.0.1",
                remote_port=8000,
            ),
            "bridge": bridge_session_argv(settings, remote_port=8000, remote_command=["serve"]),
            "rsync": shlex.split(
                rsync_argv(attachment, ["--", "local/", ":remote/"])[2]
            ),
        }
        for name, argv in clients.items():
            with self.subTest(client=name):
                self.assertEqual(["/usr/bin/ssh", "-F", "/dev/null"], argv[:3])
        # Authentication stays in the user's own configuration.
        self.assertNotIn("-F", OpenSshTransport(settings)._master_argv())

    async def test_a_successful_probe_clears_slow_probe_failures(self) -> None:
        ok = ProcessResult(0, b"", b"", False, False)
        slow = CommandTimedOut("probe timed out")
        with self.mocked_master([slow, ok, slow, ok]) as supervisor:
            for _ in range(4):
                current = await supervisor.connection_attachment()
            health = await supervisor.health(probe=False)

        self.assertEqual(1, current.generation)
        self.assertEqual(0, health["probe_failures"])
        self.assertIsNotNone(health["last_probe_seconds"])

    async def test_slow_probe_on_a_master_that_stopped_answering_replaces_it(self) -> None:
        with self.mocked_master(
            CommandTimedOut("probe timed out"), alive=[True, False]
        ) as supervisor:
            current = await supervisor.connection_attachment()

        self.assertEqual(2, current.generation)

    async def test_refused_probe_on_a_live_master_replaces_it_at_once(self) -> None:
        refused = ProcessResult(255, b"", b"mux_client_request_session: failed", False, False)
        with self.mocked_master([refused]) as supervisor:
            current = await supervisor.connection_attachment()

        self.assertEqual(2, current.generation)

    async def test_refused_session_counts_like_a_slow_probe(self) -> None:
        refused = ProcessResult(
            255,
            b"",
            b"mux_client_request_session: session request failed: Session open refused by peer\n",
            False,
            False,
        )
        with self.mocked_master([refused] * 3) as supervisor:
            generations, probes = [], []
            for _ in range(3):
                generations.append((await supervisor.connection_attachment()).generation)
                probes.append((await supervisor.health())["last_probe"])

        self.assertEqual([1, 1, 2], generations)
        self.assertEqual(["busy", "busy", None], probes)

    async def test_new_master_survives_a_slow_first_session(self) -> None:
        self.update_state(slow_probes=1, slow_seconds=1.0)
        supervisor = self.supervisor(probe_timeout=0.3)
        try:
            result = await supervisor.execute("after-slow-login")
        finally:
            await supervisor.close()

        self.assertEqual("ran:after-slow-login\n", result.stdout)
        self.assertEqual(1, self.read_state()["master_starts"])

    async def test_slow_reconnect_is_recorded_and_maintenance_survives(self) -> None:
        self.update_state(slow_probes=100, slow_seconds=1.0)
        supervisor = self.supervisor(probe_timeout=0.2, probe_failures=2)
        await supervisor.start()
        try:
            for _ in range(200):
                health = await supervisor.health()
                if health["consecutive_failures"]:
                    break
                await asyncio.sleep(0.02)
            self.assertEqual("offline", health["connection"])
            self.assertIn("session probe failed", health["last_error"])
            self.assertFalse(supervisor.maintenance.done())

            self.update_state(slow_probes=0)
            connected = await supervisor.reconnect()
        finally:
            await supervisor.close()

        self.assertEqual("connected", connected["connection"])

    async def test_background_probe_tolerates_one_slow_session(self) -> None:
        supervisor = self.supervisor(probe_interval=0.05, probe_timeout=0.3)
        await supervisor.start()
        try:
            for _ in range(100):
                if (await supervisor.health())["connection"] == "connected":
                    break
                await asyncio.sleep(0.02)
            self.update_state(slow_probes=1, slow_seconds=1.0)
            saw_failure = False
            for _ in range(200):
                health = await supervisor.health()
                saw_failure = saw_failure or health["probe_failures"] == 1
                if saw_failure and health["probe_failures"] == 0:
                    break
                await asyncio.sleep(0.02)
        finally:
            await supervisor.close()

        self.assertTrue(saw_failure)
        self.assertEqual(0, health["probe_failures"])
        self.assertEqual(1, self.read_state()["master_starts"])

    async def test_authentication_state_survives_and_manual_reconnects(self) -> None:
        self.update_state(auth_required=True)
        supervisor = self.supervisor()
        try:
            with self.assertRaises(ConnectionUnavailable):
                await supervisor.execute("first")
            unavailable = await supervisor.health()
            self.update_state(auth_required=False)
            connected = await supervisor.reconnect()
            result = await supervisor.execute("after-login")
        finally:
            await supervisor.close()

        self.assertEqual("authentication_required", unavailable["connection"])
        self.assertIn("authentication required", unavailable["last_error"])
        self.assertEqual("connected", connected["connection"])
        self.assertEqual("ran:after-login\n", result.stdout)

    async def test_reconnect_keeps_a_healthy_master_unless_forced(self) -> None:
        supervisor = self.supervisor()
        try:
            await supervisor.execute("first")
            kept = await supervisor.reconnect()
            starts_after_plain = self.read_state()["master_starts"]
            forced = await supervisor.reconnect(force=True)
        finally:
            await supervisor.close()

        self.assertEqual(1, kept["generation"])
        self.assertEqual(1, starts_after_plain)
        self.assertEqual(2, forced["generation"])
        self.assertEqual(2, self.read_state()["master_starts"])

    async def test_maintenance_does_not_repeat_a_manual_reconnect(self) -> None:
        self.update_state(offline=True)
        supervisor = self.supervisor(probe_interval=60.0)
        await supervisor.start()
        try:
            for _ in range(200):
                if (await supervisor.health())["consecutive_failures"]:
                    break
                await asyncio.sleep(0.02)
            self.update_state(offline=False)
            connected = await supervisor.reconnect()
            # Give a mistaken second reconnect by maintenance time to happen.
            for _ in range(75):
                if self.read_state()["master_starts"] > 1:
                    break
                await asyncio.sleep(0.02)
        finally:
            await supervisor.close()

        self.assertEqual("connected", connected["connection"])
        self.assertEqual(1, self.read_state()["master_starts"])

    async def test_new_gateway_adopts_a_master_through_a_slow_probe(self) -> None:
        first = self.supervisor()
        second = self.supervisor(probe_timeout=0.3)
        try:
            await first.execute("before-restart")
            self.update_state(slow_probes=1, slow_seconds=1.0)
            result = await second.execute("after-restart")
        finally:
            await second.close()
            await first.close()

        self.assertEqual("ran:after-restart\n", result.stdout)
        self.assertEqual(1, self.read_state()["master_starts"])

    async def test_master_logs_are_preserved_per_generation(self) -> None:
        self.update_state(offline=True)
        supervisor = self.supervisor()
        try:
            with self.assertRaises(ConnectionUnavailable):
                await supervisor.execute("before-login")
            self.update_state(offline=False)
            await supervisor.reconnect()
        finally:
            await supervisor.close()

        logs = sorted(self.root.glob("ssh.ctl.g*.log"))
        self.assertGreaterEqual(len(logs), 2)
        self.assertEqual(len(logs), len({log.name for log in logs}))

    async def test_close_kills_master_waiting_for_browser_auth(self) -> None:
        self.update_state(auth_wait=True)
        supervisor = self.supervisor(connect_timeout=30.0)
        await supervisor.start()
        auth_pid = None
        for _ in range(100):
            auth_pid = self.read_state().get("auth_wait_pid")
            if auth_pid:
                break
            await asyncio.sleep(0.01)

        await supervisor.close()

        self.assertIsNotNone(auth_pid)
        with self.assertRaises(ProcessLookupError):
            os.kill(int(auth_pid), 0)

    async def test_cancelled_client_leaves_pending_sign_in_running(self) -> None:
        self.update_state(auth_wait=True)
        supervisor = self.supervisor(connect_timeout=30.0)
        attachment = asyncio.create_task(supervisor.connection_attachment())
        try:
            for _ in range(100):
                if self.read_state().get("auth_wait_pid"):
                    break
                await asyncio.sleep(0.01)
            pid = self.read_state()["auth_wait_pid"]
            attachment.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await attachment
            with self.assertRaises(TimeoutError):
                await asyncio.wait_for(supervisor.connection_attachment(), 0.2)
            os.kill(pid, 0)
            self.assertEqual(1, self.read_state()["master_attempts"])
        finally:
            await supervisor.close()

    async def test_a_stalled_handshake_is_abandoned_and_tried_again(self) -> None:
        self.update_state(stalled_starts=1)
        supervisor = self.supervisor(
            connect_timeout=0.4, signin_timeout=60.0, connection_attempts=2
        )
        try:
            async with asyncio.timeout(8):
                result = await supervisor.execute("whoami")
        finally:
            await supervisor.close()
        self.assertEqual("ran:whoami\n", result.stdout)
        self.assertEqual(2, self.read_state()["master_attempts"])

    async def test_sign_in_has_its_own_longer_limit(self) -> None:
        self.update_state(auth_wait=True)
        supervisor = self.supervisor(connect_timeout=0.2, signin_timeout=1.5)
        started = asyncio.get_running_loop().time()
        try:
            with self.assertRaisesRegex(ConnectionUnavailable, "Waiting on browser"):
                await supervisor.execute("whoami", timeout=10)
            self.assertGreater(asyncio.get_running_loop().time() - started, 1.4)
            self.assertEqual("authentication_required", (await supervisor.health())["connection"])
        finally:
            await supervisor.close()

    async def test_sleep_during_a_handshake_starts_another_at_once(self) -> None:
        self.update_state(stalled_starts=1)
        supervisor = self.supervisor(connect_timeout=60.0, connection_attempts=2)
        with mock.patch(
            "pazuzu.transport.SleepClock.slept", side_effect=[0.0, 3600.0, *[0.0] * 1000]
        ):
            try:
                async with asyncio.timeout(10):
                    await supervisor.execute("whoami")
            finally:
                await supervisor.close()
        self.assertEqual(2, self.read_state()["master_attempts"])

    async def test_waking_replaces_a_connection_that_does_not_answer(self) -> None:
        supervisor = self.supervisor(probe_timeout=30.0)
        await supervisor.start()
        try:
            await supervisor.execute("whoami")
            self.gateway_log()
            self.update_state(slow_probes=1, slow_seconds=20.0)
            with (
                mock.patch("pazuzu.supervisor.WAKE_PROBE_SECONDS", 0.3),
                mock.patch.object(
                    supervisor._network, "change",
                    side_effect=["machine slept for 60s", *[None] * 1000],
                ),
            ):
                async with asyncio.timeout(8):
                    while supervisor._generation == 1:
                        await asyncio.sleep(0.05)
                    self.assertEqual("ran:again\n", (await supervisor.execute("again")).stdout)
        finally:
            await supervisor.close()
        (_, event, fields), = self.gateway_log()
        self.assertEqual("master_replaced", event)
        self.assertIn("machine slept for 60s", fields["reason"])

    async def test_waking_keeps_a_connection_that_still_answers(self) -> None:
        supervisor = self.supervisor()
        await supervisor.start()
        try:
            await supervisor.execute("whoami")
            with mock.patch.object(
                supervisor._network, "change",
                side_effect=["machine slept for 6s", *[None] * 1000],
            ):
                await asyncio.sleep(1.5)
            self.assertEqual(1, supervisor._generation)
        finally:
            await supervisor.close()
        self.assertEqual(1, self.read_state()["master_starts"])

    async def test_a_returning_network_ends_the_backoff(self) -> None:
        self.update_state(offline=True)
        supervisor = self.supervisor()
        await supervisor.start()
        try:
            with self.assertRaises(ConnectionUnavailable):
                await supervisor.execute("whoami")
            supervisor._next_attempt += 300
            self.update_state(offline=False)
            with mock.patch.object(
                supervisor._network, "change",
                side_effect=["network address changed", *[None] * 1000],
            ):
                async with asyncio.timeout(8):
                    while (await supervisor.health())["connection"] != "connected":
                        await asyncio.sleep(0.05)
        finally:
            await supervisor.close()

    async def test_a_standby_replaces_a_lost_master_without_signing_in_again(self) -> None:
        with mock.patch("pazuzu.standby.CHECK_SECONDS", 0.05):
            supervisor = self.supervisor(standby=True)
            await supervisor.start()
            try:
                await supervisor.execute("whoami")
                primary = supervisor.transport._master.pid
                await self.wait_for_standby(supervisor)
                spare = supervisor._standby._spare._master.pid
                self.assertNotEqual(primary, spare)
                self.gateway_log()
                supervisor._standby._wanted = lambda: False
                self.update_state(auth_required=True)
                os.kill(primary, signal.SIGKILL)
                supervisor.transport._master.wait()
                self.assertEqual("ran:again\n", (await supervisor.execute("again")).stdout)
                self.assertEqual(spare, supervisor.transport._master.pid)
                self.assertEqual(2, self.read_state()["master_starts"])
                self.assertEqual("standby_used", self.gateway_log()[0][1])
                self.assertEqual("missing", (await supervisor.health())["standby"])
            finally:
                await supervisor.close()
        self.assertEqual([], [p.name for p in self.root.glob("ssh.ctl.s[0-9]*") if p.suffix != ".log"])

    async def test_a_dead_standby_falls_back_to_a_new_sign_in(self) -> None:
        with mock.patch("pazuzu.standby.CHECK_SECONDS", 0.05):
            supervisor = self.supervisor(standby=True)
            await supervisor.start()
            try:
                await supervisor.execute("whoami")
                await self.wait_for_standby(supervisor)
                supervisor._standby._wanted = lambda: False
                for process in (supervisor._standby._spare._master, supervisor.transport._master):
                    process.kill()
                    process.wait()
                self.assertEqual("ran:again\n", (await supervisor.execute("again")).stdout)
                self.assertEqual(3, self.read_state()["master_starts"])
            finally:
                await supervisor.close()

    async def test_a_new_gateway_stops_the_standby_of_a_crashed_one(self) -> None:
        with mock.patch("pazuzu.standby.CHECK_SECONDS", 0.05):
            crashed = self.supervisor(standby=True)
            await crashed.start()
            await crashed.execute("whoami")
            await self.wait_for_standby(crashed)
            left_over = crashed._standby._spare._master
            for task in (crashed._standby._task, crashed._maintainer):
                task.cancel()
            successor = self.supervisor(standby=True)
            await successor.start()
            try:
                async with asyncio.timeout(8):
                    while left_over.poll() is None:
                        await asyncio.sleep(0.05)
                self.assertEqual(crashed._generation, 1)
                self.assertEqual("ran:again\n", (await successor.execute("again")).stdout)
            finally:
                await successor.close()

    async def test_a_gateway_that_stops_while_checking_the_standby_stops_it_too(self) -> None:
        with mock.patch("pazuzu.standby.CHECK_SECONDS", 0.05):
            supervisor = self.supervisor(standby=True)
            await supervisor.start()
            await supervisor.execute("whoami")
            await self.wait_for_standby(supervisor)
            spare = supervisor._standby._spare._master
            checking = asyncio.Event()

            async def hang(_spare: object) -> bool:
                checking.set()
                await asyncio.Event().wait()
                return True

            with mock.patch.object(supervisor._standby, "_usable", hang):
                supervisor.transport._master.kill()
                supervisor.transport._master.wait()
                pending = asyncio.create_task(supervisor.execute("again"))
                await asyncio.wait_for(checking.wait(), 8)
                await supervisor.close()
            await asyncio.gather(pending, return_exceptions=True)
        self.assertIsNotNone(spare.poll())

    async def test_a_start_cancelled_while_ssh_is_spawned_leaves_no_process(self) -> None:
        spawned: list[subprocess.Popen[bytes]] = []
        entered, release = threading.Event(), threading.Event()

        def spawn(*arguments: object) -> subprocess.Popen[bytes]:
            entered.set()
            release.wait(8)
            spawned.append(_spawn_master(*arguments))
            return spawned[-1]

        transport = self.supervisor().transport
        with mock.patch("pazuzu.transport._spawn_master", spawn):
            start = asyncio.create_task(transport.start_master())
            await asyncio.to_thread(entered.wait, 8)
            start.cancel()
            await asyncio.sleep(0.05)
            release.set()
            with self.assertRaises(asyncio.CancelledError):
                await start
            async with asyncio.timeout(8):
                while not spawned:
                    await asyncio.sleep(0.02)
        self.addCleanup(spawned[0].kill)
        self.assertIsNotNone(spawned[0].poll())

    async def test_a_standby_that_cannot_sign_in_reports_missing_while_it_waits(self) -> None:
        with mock.patch("pazuzu.standby.CHECK_SECONDS", 0.05):
            supervisor = self.supervisor(standby=True)
            with mock.patch(
                "pazuzu.standby.OpenSshTransport.start_master",
                side_effect=ConnectionUnavailable("refused"),
            ) as attempt:
                supervisor._state = "connected"
                supervisor._standby.start()
                async with asyncio.timeout(8):
                    while not attempt.called:
                        await asyncio.sleep(0.02)
                self.assertEqual("missing", supervisor._standby.state)
                await supervisor.close()

    def test_a_standby_needs_room_for_its_longer_control_path(self) -> None:
        path = Path("/" + "x" * 94)
        SshSettings("host", path).validate()
        with self.assertRaisesRegex(ValueError, "too long"):
            SshSettings("host", path, standby=True).validate()

    async def wait_for_standby(self, supervisor: OpenSshSupervisor) -> None:
        async with asyncio.timeout(8):
            while (await supervisor.health())["standby"] != "ready":
                await asyncio.sleep(0.02)

    async def test_background_maintenance_waits_for_manual_reauthentication(self) -> None:
        self.update_state(auth_required=True)
        supervisor = self.supervisor(probe_interval=0.01)
        await supervisor.start()
        try:
            with self.assertRaises(ConnectionUnavailable):
                await supervisor.execute("before-login")
            self.assertEqual(0, (await supervisor.health())["retry_in_seconds"])
            with self.assertRaises(ConnectionUnavailable):
                await supervisor.connection_attachment()
            with self.assertRaises(ConnectionUnavailable):
                await supervisor._check(supervisor._generation)
            await asyncio.sleep(0.1)
            self.assertEqual(1, self.read_state()["master_attempts"])

            self.update_state(auth_required=False)
            connected = await supervisor.reconnect()
        finally:
            await supervisor.close()

        self.assertEqual("connected", connected["connection"])
        self.assertEqual(2, self.read_state()["master_attempts"])

    async def test_background_probe_repairs_a_poisoned_master(self) -> None:
        supervisor = self.supervisor(probe_interval=0.05)
        await supervisor.start()
        try:
            for _ in range(100):
                if (await supervisor.health())["connection"] == "connected":
                    break
                await asyncio.sleep(0.02)
            self.update_state(healthy=False)
            for _ in range(150):
                current = await supervisor.health()
                if (
                    self.read_state().get("master_starts") == 2
                    and current["connection"] == "connected"
                ):
                    break
                await asyncio.sleep(0.02)
            health = await supervisor.health(probe=True)
        finally:
            await supervisor.close()

        state = self.read_state()
        self.assertEqual(2, state["master_starts"], state.get("events"))
        self.assertEqual("connected", health["connection"])
        self.assertTrue(health["session_healthy"])

    async def test_idle_gateway_recovers_an_exited_master_before_the_next_probe(self) -> None:
        supervisor = self.supervisor(probe_interval=60)
        try:
            await supervisor.execute("first")
            await supervisor.start()
            await asyncio.sleep(0)
            os.kill(int(self.read_state()["master_pid"]), signal.SIGKILL)
            async with asyncio.timeout(4):
                while (await supervisor.health())["generation"] == 1:
                    await asyncio.sleep(0.02)
            self.assertEqual(2, self.read_state()["master_starts"])
        finally:
            await supervisor.close()

    async def test_master_process_death_is_recovered_on_the_next_command(self) -> None:
        supervisor = self.supervisor()
        try:
            await supervisor.execute("first")
            os.kill(int(self.read_state()["master_pid"]), signal.SIGKILL)
            for _ in range(100):
                if not (self.root / "ssh.ctl").exists():
                    break
                await asyncio.sleep(0.01)
            recovered = await supervisor.execute("after-death")
        finally:
            await supervisor.close()

        self.assertEqual("ran:after-death\n", recovered.stdout)
        self.assertEqual(2, self.read_state()["master_starts"])

    async def test_new_gateway_adopts_a_healthy_orphaned_master(self) -> None:
        first = self.supervisor()
        second = self.supervisor()
        try:
            await first.execute("before-restart")
            result = await second.execute("after-restart")
        finally:
            await second.close()
            await first.close()

        self.assertEqual("ran:after-restart\n", result.stdout)
        self.assertEqual(1, self.read_state()["master_starts"])

    async def test_background_start_adopts_a_healthy_orphaned_master(self) -> None:
        first = self.supervisor()
        second = self.supervisor()
        try:
            await first.execute("before-restart")
            await second.start()
            for _ in range(100):
                if (await second.health())["connection"] == "connected":
                    break
                await asyncio.sleep(0.02)
            result = await second.execute("after-restart")
        finally:
            await second.close()
            await first.close()

        self.assertEqual("ran:after-restart\n", result.stdout)
        self.assertEqual(1, self.read_state()["master_starts"])

    async def test_unreachable_recorded_master_is_reaped_before_replacement(self) -> None:
        first = self.supervisor()
        second = self.supervisor()
        await first.execute("before-crash")
        old_pid = int(self.read_state()["master_pid"])
        await first.detach()
        (self.root / "ssh.ctl").unlink()

        try:
            result = await second.execute("after-crash")
            await first.transport._stop_owned_master()
        finally:
            await second.close()

        self.assertEqual("ran:after-crash\n", result.stdout)
        self.assertEqual(2, self.read_state()["master_starts"])
        with self.assertRaises(ProcessLookupError):
            os.kill(old_pid, 0)

    async def test_background_retry_recovers_after_transient_outage(self) -> None:
        supervisor = self.supervisor(probe_interval=0.05)
        await supervisor.start()
        try:
            await supervisor.execute("first")
            self.update_state(healthy=False, offline=True)
            with mock.patch("pazuzu.supervisor._bounded_backoff", return_value=0.05):
                for _ in range(100):
                    if (await supervisor.health())["connection"] == "offline":
                        break
                    await asyncio.sleep(0.02)
                self.update_state(offline=False)
                for _ in range(200):
                    if (await supervisor.health())["connection"] == "connected":
                        break
                    await asyncio.sleep(0.02)
            result = await supervisor.execute("after-network")
            health = await supervisor.health()
        finally:
            await supervisor.close()

        self.assertEqual("ran:after-network\n", result.stdout)
        self.assertEqual("connected", health["connection"])


if __name__ == "__main__":
    unittest.main()
