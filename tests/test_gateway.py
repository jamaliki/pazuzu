from __future__ import annotations

import asyncio
import contextlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from pazuzu import PazuzuClient, SlurmJob, SlurmResources
from pazuzu.errors import (
    CommandNotStarted,
    CommandTimedOut,
    ConnectionUnavailable,
    GatewayUnavailable,
    PazuzuError,
    UncertainExecution,
)
from pazuzu.gateway import GatewayServer, call_gateway, execute_via_gateway
from pazuzu.ssh import OpenSshSupervisor, SshSettings


def process_alive(pid: object) -> bool:
    try:
        os.kill(int(pid), 0)
    except (OSError, TypeError, ValueError):
        return False
    return True


class GatewayTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.state_path = self.root / "state.json"
        self.socket_path = self.root / "gateway.sock"
        self.environment = mock.patch.dict(
            os.environ, {"PAZUZU_FAKE_SSH_STATE": str(self.state_path)}
        )
        self.environment.start()
        # Connection events the gateway logs are not under test here.
        self.quiet = mock.patch("sys.stderr", new_callable=io.StringIO)
        self.quiet.start()
        settings = SshSettings(
            host="test-host",
            control_path=self.root / "ssh.ctl",
            ssh_binary=str(Path(__file__).with_name("fake_ssh.py")),
            connect_timeout=1.0,
            probe_timeout=2.0,
            probe_interval=60.0,
            connection_attempts=1,
        )
        self.server = GatewayServer(OpenSshSupervisor(settings), self.socket_path)
        self.server_task = asyncio.create_task(self.server.serve())
        for _ in range(100):
            if self.socket_path.exists():
                break
            await asyncio.sleep(0.01)

    async def asyncTearDown(self) -> None:
        self.server.stop_event.set()
        await self.server_task
        self.quiet.stop()
        self.environment.stop()
        self.temporary.cleanup()

    def state(self) -> dict[str, object]:
        return json.loads(self.state_path.read_text())

    def update_state(self, **values: object) -> None:
        current = self.state() if self.state_path.exists() else {}
        current.update(values)
        temporary = self.state_path.with_suffix(".test.tmp")
        temporary.write_text(json.dumps(current))
        os.replace(temporary, self.state_path)

    async def test_independent_clients_share_one_master(self) -> None:
        first, second = await asyncio.gather(
            execute_via_gateway(self.socket_path, "one"),
            execute_via_gateway(self.socket_path, "two"),
        )
        status = await call_gateway(self.socket_path, "status", {"probe": True})

        self.assertEqual("ran:one\n", first["stdout"])
        self.assertEqual("ran:two\n", second["stdout"])
        self.assertEqual(1, self.state()["master_starts"])
        self.assertEqual("connected", status["connection"])
        self.assertTrue(status["session_healthy"])

    async def test_client_accepts_large_valid_gateway_responses(self) -> None:
        result = await execute_via_gateway(self.socket_path, "large-gateway-output")

        self.assertEqual(128 * 1024, len(result["stdout"]))
        self.assertFalse(result["stdout_truncated"])

    async def test_shell_attachment_exposes_only_the_current_master_snapshot(self) -> None:
        descriptor = await call_gateway(self.socket_path, "shell_attachment")

        self.assertEqual(
            {
                "host": "test-host",
                "ssh_binary": str(Path(__file__).with_name("fake_ssh.py")),
                "control_path": str(self.root / "ssh.ctl"),
                "generation": 1,
            },
            descriptor,
        )

    async def test_connection_attachment_exposes_the_same_probed_master(self) -> None:
        descriptor = await call_gateway(self.socket_path, "connection_attachment")

        self.assertEqual("test-host", descriptor["host"])
        self.assertEqual(str(self.root / "ssh.ctl"), descriptor["control_path"])
        self.assertEqual(1, descriptor["generation"])

    async def test_shell_attachment_rejects_parameters(self) -> None:
        with self.assertRaisesRegex(PazuzuError, "params must be empty"):
            await call_gateway(
                self.socket_path,
                "shell_attachment",
                {"ssh_option": "ProxyCommand=attacker"},
            )

        with self.assertRaisesRegex(PazuzuError, "params must be empty"):
            await call_gateway(
                self.socket_path,
                "connection_attachment",
                {"host": "other-host"},
            )

    async def test_disconnect_cancels_only_the_abandoned_channel(self) -> None:
        reader, writer = await asyncio.open_unix_connection(self.socket_path)
        request = {
            "v": 1,
            "id": "abandoned",
            "op": "execute",
            "params": {
                "command": "sleep",
                "stdin_base64": "",
                "timeout_seconds": 60,
                "retry_safe": False,
            },
        }
        writer.write(json.dumps(request).encode() + b"\n")
        await writer.drain()
        del reader
        session_pid = None
        for _ in range(1000):
            if self.state_path.exists():
                session_pid = self.state().get("session_pid")
                if session_pid:
                    break
            await asyncio.sleep(0.01)
        self.assertTrue(process_alive(session_pid), self.state())
        writer.close()
        await writer.wait_closed()
        for _ in range(200):
            if not process_alive(session_pid):
                break
            await asyncio.sleep(0.01)

        self.assertFalse(process_alive(session_pid))
        recovered = await execute_via_gateway(self.socket_path, "after-cancel")
        self.assertEqual("ran:after-cancel\n", recovered["stdout"])
        self.assertEqual(1, self.state()["master_starts"])

    async def running_session_pid(self) -> int:
        for _ in range(1000):
            if self.state_path.exists() and self.state().get("session_pid"):
                return int(self.state()["session_pid"])
            await asyncio.sleep(0.01)
        self.fail("the long-running session never started")

    async def test_a_long_command_does_not_block_other_clients(self) -> None:
        long = asyncio.create_task(execute_via_gateway(self.socket_path, "sleep", timeout=60))
        session_pid = await self.running_session_pid()
        try:
            quick, status = await asyncio.wait_for(
                asyncio.gather(
                    execute_via_gateway(self.socket_path, "quick"),
                    call_gateway(self.socket_path, "status", {"probe": True}),
                ),
                10,
            )
            self.assertFalse(long.done())
            self.assertTrue(process_alive(session_pid))
        finally:
            long.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await long

        self.assertEqual("ran:quick\n", quick["stdout"])
        self.assertTrue(status["session_healthy"])
        self.assertGreaterEqual(status["operations_active"], 1)

    async def test_stop_does_not_wait_for_running_requests(self) -> None:
        long = asyncio.create_task(execute_via_gateway(self.socket_path, "sleep", timeout=60))
        session_pid = await self.running_session_pid()

        self.server.request_stop()
        await asyncio.wait_for(asyncio.shield(self.server_task), 10)

        with self.assertRaises(PazuzuError):
            await long
        self.assertFalse(process_alive(session_pid))

    async def test_requests_that_arrive_during_shutdown_are_refused(self) -> None:
        self.server._closing = True

        with self.assertRaises(PazuzuError):
            await execute_via_gateway(self.socket_path, "after-shutdown-began")

        events = self.state().get("events", []) if self.state_path.exists() else []
        self.assertNotIn(["session", "after-shutdown-began", True], events)

    async def test_reconnect_is_forced_only_on_request(self) -> None:
        await execute_via_gateway(self.socket_path, "first")

        kept = await call_gateway(self.socket_path, "reconnect")
        forced = await call_gateway(self.socket_path, "reconnect", {"force": True})
        with self.assertRaisesRegex(PazuzuError, "boolean"):
            await call_gateway(self.socket_path, "reconnect", {"force": "yes"})

        self.assertEqual(1, kept["generation"])
        self.assertEqual(2, forced["generation"])

    async def test_gateway_exits_when_maintenance_dies(self) -> None:
        settings = SshSettings(
            host="test-host",
            control_path=self.root / "other.ctl",
            ssh_binary=str(Path(__file__).with_name("fake_ssh.py")),
        )
        supervisor = OpenSshSupervisor(settings)

        async def broken() -> None:
            raise ValueError("maintenance bug")

        server = GatewayServer(supervisor, self.root / "other.sock")
        with mock.patch.object(supervisor, "_maintain", new=broken):
            serving = asyncio.create_task(server.serve())
            done, _ = await asyncio.wait({serving}, timeout=1.0)
            if not done:
                server.request_stop()
                with contextlib.suppress(Exception):
                    await serving
                self.fail("the gateway kept serving without SSH maintenance")
        with self.assertRaisesRegex(ValueError, "maintenance bug"):
            serving.result()
        self.assertFalse((self.root / "other.sock").exists())

    async def test_auth_expiry_keeps_gateway_alive_and_recovers_after_login(self) -> None:
        await execute_via_gateway(self.socket_path, "before-expiry")
        self.update_state(healthy=False, auth_required=True)

        with self.assertRaisesRegex(PazuzuError, "authentication required"):
            await execute_via_gateway(self.socket_path, "during-expiry")
        unavailable = await call_gateway(self.socket_path, "status")

        self.assertEqual("authentication_required", unavailable["connection"])
        self.assertEqual("running", unavailable["gateway"])
        self.assertIn("authentication required", unavailable["last_error"])

        self.update_state(auth_required=False)
        connected = await call_gateway(self.socket_path, "reconnect")
        recovered = await execute_via_gateway(self.socket_path, "after-login")

        self.assertEqual("connected", connected["connection"])
        self.assertEqual("ran:after-login\n", recovered["stdout"])

    async def test_clients_can_tell_which_failures_sent_nothing(self) -> None:
        client = PazuzuClient(self.socket_path)
        await client.run("connect")
        with self.assertRaises(CommandTimedOut) as running:
            await client.run("sleep", timeout=0.5)
        self.assertNotIsInstance(running.exception, CommandNotStarted)
        self.assertTrue(running.exception.may_have_started)

        self.update_state(fail_next=True)
        with self.assertRaises(UncertainExecution) as lost:
            await client.run("mutating-command")
        self.assertTrue(lost.exception.may_have_started)

        slots = self.server.supervisor.transport.budget.operations()
        held = [slots.acquire(timeout=0) for _ in range(slots.size)]
        try:
            with self.assertRaises(CommandNotStarted) as queued:
                await client.run("queued", timeout=0.2)
        finally:
            for lease in held:
                lease.release()
        self.assertFalse(queued.exception.may_have_started)

        with self.assertRaises(PazuzuError) as rejected:
            await client.run("late", timeout=-1)
        self.assertFalse(rejected.exception.may_have_started)

        self.update_state(auth_required=True)
        with self.assertRaises(ConnectionUnavailable) as offline:
            await client.reconnect(force=True)
        self.assertFalse(offline.exception.may_have_started)

        with self.assertRaises(GatewayUnavailable) as absent:
            await PazuzuClient(self.root / "absent.sock").run("whoami")
        self.assertFalse(absent.exception.may_have_started)

    async def test_public_client_encodes_common_run_patterns(self) -> None:
        client = PazuzuClient(self.socket_path)

        echoed = await client.run("cat", stdin="hello")
        scripted = await client.run_script("python3", "print('hello')\n")
        queue = await client.slurm_queue()
        job = await client.inspect_slurm_job("12345")
        tail = await client.tail("/remote/log file.txt", lines=20)

        self.assertEqual("hello", echoed.stdout)
        self.assertEqual("print('hello')\n", scripted.stdout)
        self.assertIn("squeue -u", queue.stdout)
        self.assertEqual("ran:scontrol show job -o 12345\n", job.stdout)
        self.assertEqual("ran:tail -n 20 -- '/remote/log file.txt'\n", tail.stdout)

    async def test_public_client_replays_only_explicit_reads(self) -> None:
        client = PazuzuClient(self.socket_path)
        await client.run("connect")

        self.update_state(fail_next=True)
        with self.assertRaisesRegex(PazuzuError, "not replayed"):
            await client.run("mutating-command")

        self.update_state(fail_next=True)
        result = await client.read("read-only-command")

        self.assertTrue(result.replayed)
        sessions = [event[1] for event in self.state()["events"] if event[0] == "session"]
        self.assertEqual(1, sessions.count("mutating-command"))
        self.assertEqual(2, sessions.count("read-only-command"))

    async def test_public_client_validates_bounded_helpers(self) -> None:
        client = PazuzuClient(self.socket_path)

        with self.assertRaisesRegex(ValueError, "ASCII decimal"):
            await client.inspect_slurm_job("job-1")
        with self.assertRaisesRegex(ValueError, "absolute POSIX"):
            await client.tail("relative.log")
        with self.assertRaisesRegex(ValueError, "between 1 and 1000"):
            await client.tail("/remote/log", lines=0)

    async def test_public_client_owns_generic_slurm_lifecycle(self) -> None:
        client = PazuzuClient(self.socket_path)
        job = SlurmJob(
            name="client-smoke",
            argv=("python3", "-m", "train", "--label", "hello world"),
            cwd="/remote/repo",
            log_dir="/remote/logs",
            resources=SlurmResources(
                memory_gb_per_node=32,
                time_limit="02:00:00",
                cpus_per_task=4,
                gpus_per_node=1,
                partition="gpu",
            ),
            environment={"RUN_MODE": "smoke test"},
        )

        handle = await client.submit_slurm(job)
        running = await client.slurm_status(handle.job_id)
        cancelled = await client.cancel_slurm(handle.job_id)
        terminal = await client.slurm_status(handle.job_id)

        self.assertEqual("12345", handle.job_id)
        self.assertEqual("/remote/logs/client-smoke-12345.out", handle.stdout_path)
        self.assertEqual("RUNNING", running.state)
        self.assertFalse(running.terminal)
        self.assertEqual(0, cancelled.exit_code)
        self.assertEqual("CANCELLED", terminal.state)
        self.assertTrue(terminal.terminal)
        sessions = [e[1] for e in self.state()["events"] if e[0] == "session"]
        self.assertEqual(2, sum("squeue -h" in c and "sacct -n" in c for c in sessions))
        self.assertFalse(any(c.startswith("sacct -n") for c in sessions))
        script = self.state()["last_sbatch_script"]
        self.assertIn("#SBATCH --mem=32G", script)
        self.assertIn("#SBATCH --gres=gpu:1", script)
        self.assertIn("export RUN_MODE='smoke test'", script)
        self.assertIn("exec python3 -m train --label 'hello world'", script)


if __name__ == "__main__":
    unittest.main()
