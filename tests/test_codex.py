import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from pazuzu import codex
from pazuzu.cli import _parser
from pazuzu.errors import PazuzuError, UncertainExecution


def reply(text):
    return SimpleNamespace(stdout=text, stderr="", exit_code=0, stdout_truncated=False)


class CodexTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.client = AsyncMock()
        self.client.socket_path = Path("/tmp/test")
        self.client.health.return_value = {"session_healthy": True}

    async def test_host_key(self):
        key = "AAAAC3NzaC1lZDI1NTE5AAAAI" + "A" * 43
        record = f"worker-key 1 cpu-1 ssh-ed25519 {key}"
        live = reply("1|RUNNING|cpu-1")
        self.client.read.side_effect = [live, reply(record)]
        self.assertEqual(await codex.worker_key(self.client), f"pazuzu-codex ssh-ed25519 {key}")
        for bad in (record.replace("cpu-1", "cpu-2"), record.replace(" 1 ", " 2 "),
                    record + "\nextra", "", record[:-1]):
            self.client.read.side_effect = [live, reply(bad)]
            with self.assertRaises(PazuzuError):
                await codex.worker_key(self.client)

    def prepare_up(self):
        folder = self.enterContext(tempfile.TemporaryDirectory())
        self.client.socket_path = Path(folder).resolve() / "gateway.sock"
        self.enterContext(patch("pazuzu.codex.sys.platform", "darwin"))
        self.enterContext(patch("pazuzu.codex.default_socket_path", return_value=self.client.socket_path))
        self.enterContext(patch("pazuzu.launchd._program_arguments", return_value=[
            "/bin/pazuzu", "codex", "serve", "42", "/uv/python",
        ]))
        return self.enterContext(patch("pazuzu.launchd.install_codex", return_value="agent"))

    async def test_up_reuses_pending_and_running(self):
        install = self.prepare_up()
        for row in ("42|PENDING|", "42|RUNNING|cpu-1"):
            self.client.read.side_effect = [reply(row), reply("")]
            result = await codex.up(self.client, 120, "cpu", None, memory_gb=16)
            self.assertTrue(result["reused"])
            install.assert_called_with("42", "/uv/python")
        self.client.submit_slurm.assert_not_awaited()

    async def test_up_requests_memory_for_one_cpu_worker(self):
        self.prepare_up()
        args = _parser().parse_args(["codex", "up", "--hours", "120", "--memory-gb", "16"])
        self.client.read.side_effect = [reply(""), reply(""), reply("/home/user")]
        self.client.submit_slurm.return_value = SimpleNamespace(job_id="123")
        await codex.up(self.client, args.hours, args.partition, args.python, memory_gb=args.memory_gb)
        self.client.submit_slurm.assert_awaited_once()
        job = self.client.submit_slurm.await_args.args[0]
        self.assertEqual(job.resources, codex.SlurmResources(16, "120:00:00", partition="cpu"))

    async def test_up_rejects_nonpositive_memory_before_reuse_or_submission(self):
        self.prepare_up()
        for memory in (0, -1):
            with self.assertRaisesRegex(ValueError, "GiB"):
                await codex.up(self.client, 120, "cpu", None, memory_gb=memory)
        self.client.read.assert_not_awaited()
        self.client.submit_slurm.assert_not_awaited()

    async def test_up_submits_once_and_reports_failed_agent(self):
        install = self.prepare_up()
        args = _parser().parse_args(["codex", "up", "--hours", "8"])
        self.client.read.side_effect = [reply(""), reply(""), reply("/home/user")]
        self.client.submit_slurm.return_value = SimpleNamespace(job_id="123")
        install.side_effect = RuntimeError("failed")
        with self.assertRaisesRegex(PazuzuError, "codex manage 123 /uv/python"):
            await codex.up(self.client, args.hours, args.partition, args.python)
        self.client.submit_slurm.assert_awaited_once()
        job = self.client.submit_slurm.await_args.args[0]
        self.assertEqual(job.resources, codex.SlurmResources(2, "08:00:00", partition="cpu"))

    async def test_up_stops_on_uncertain_submission(self):
        install = self.prepare_up()
        self.client.read.side_effect = [reply(""), reply(""), reply("/home/user")]
        self.client.submit_slurm.side_effect = UncertainExecution("lost reply")
        with self.assertRaises(UncertainExecution):
            await codex.up(self.client, 8, "cpu", None)
        self.client.submit_slurm.assert_awaited_once()
        install.assert_not_called()

    async def test_up_preflight(self):
        install = self.prepare_up()
        failed = reply("")
        failed.exit_code = 1
        for rows in ([reply("1|COMPLETING|cpu-1")], [reply(""), failed], [reply("bad")]):
            self.client.read.side_effect = rows
            with self.assertRaises(PazuzuError):
                await codex.up(self.client, 8, "cpu", None)
        self.client.submit_slurm.assert_not_awaited()
        install.assert_not_called()

    def test_preserve_ready_relay(self):
        for name, value in (("_program_arguments", ["old", "codex", "serve", "1", "/uv/python"]),
                            ("_loaded", True), ("_ready", True), ("_executable", "new")):
            self.enterContext(patch("pazuzu.launchd." + name, return_value=value))
        with patch("pazuzu.launchd._install") as install:
            codex.launchd.install_codex("1", "/uv/python")
            install.assert_not_called()

    async def test_start(self):
        args = _parser().parse_args(["codex", "start", "--partition", "cpu"])
        self.client.read.side_effect = [reply(""), reply("/home/user")]
        self.client.submit_slurm.side_effect = UncertainExecution("lost reply")
        with self.assertRaises(UncertainExecution):
            await codex.start_session(self.client, args.partition, args.time_limit)
        self.client.submit_slurm.assert_awaited_once()
        job = self.client.submit_slurm.await_args.args[0]
        self.assertEqual(job.resources, codex.SlurmResources(2, "00:30:00", partition="cpu"))
        self.assertIn("unix://", job.argv[-1])
        self.assertEqual(job.log_dir, job.cwd)

    async def test_duplicate_or_ambiguous(self):
        for rows in ("1|PENDING|\n", "1|RUNNING|cpu-1\n2|RUNNING|cpu-2\n"):
            self.client.read.return_value = reply(rows)
            with self.assertRaises(PazuzuError):
                await codex.start_session(self.client, "cpu", "00:30:00")
        self.client.submit_slurm.assert_not_awaited()

    async def test_reject_stale_or_unsafe(self):
        for rows in ("", "1|RUNNING|cpu-2", "2|RUNNING|cpu-1", "1|PENDING|cpu-1",
                     "1|RUNNING|cpu-[1,2]", "1|RUNNING|-oProxyCommand=x"):
            self.client.read.return_value = reply(rows)
            with self.assertRaises(PazuzuError):
                await codex.proxy_worker(self.client, "1", "cpu-1")

    @patch("pazuzu.attach.asyncio.create_subprocess_exec")
    @patch("pazuzu.attach.SessionBudget")
    @patch("pazuzu.attach.call_gateway")
    async def test_master_only(self, gateway, budget, spawn):
        gateway.return_value = {
            "host": "gateway", "ssh_binary": "ssh", "control_path": "/tmp/master", "generation": 1,
        }
        budget.published.return_value.bridges.return_value.acquire_async = AsyncMock()
        self.client.read.return_value = reply("1|RUNNING|cpu-1\n")
        spawn.return_value.wait.return_value = 255
        self.assertEqual(await codex.proxy_worker(self.client, "1", "cpu-1"), 255)
        spawn.assert_awaited_once()
        argv = spawn.await_args.args
        self.assertIn("ProxyCommand=/usr/bin/false", argv)
        self.assertIn("/tmp/master", argv)
        self.assertEqual(argv[-3:], ("-W", "cpu-1:22", "gateway"))
