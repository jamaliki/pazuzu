import shlex
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from pazuzu.attach import step_command
from pazuzu.cli import _parser
from pazuzu.client import PazuzuClient
from pazuzu.errors import PazuzuError


class AttachTests(unittest.IsolatedAsyncioTestCase):
    def test_quoting(self):
        argv = ["printf", "%s", "a'b $HOME; echo foo", ""]
        args = _parser().parse_args(["attach", "123", "--", *argv])
        cmd = shlex.split(step_command(args.job_id, "cpu-3", args.argv))
        self.assertEqual(cmd[-len(argv):], argv)
        self.assertIn("--jobid=123", cmd)
        self.assertIn("--nodelist=cpu-3", cmd)
        for bad in ([], ["--jobid=9"], "echo hello"):
            with self.assertRaises(ValueError):
                step_command("123", "cpu-3", bad)

    @patch("pazuzu.attach.stream")
    async def test_only_owned_running_job(self, stream):
        client = PazuzuClient()
        client.read = AsyncMock()
        for row in ("", "124|RUNNING|cpu-1", "123|PENDING|cpu-1", "123|RUNNING|cpu-[1,2]",
                    "123|RUNNING|cpu-1\n123|RUNNING|cpu-2"):
            client.read.return_value = SimpleNamespace(
                exit_code=0, stdout=row, stderr="", stdout_truncated=False
            )
            with self.assertRaises(PazuzuError):
                await client.attach_slurm("123", ["hostname"])
        stream.assert_not_awaited()
        client.read.return_value.stdout = "123|RUNNING|cpu-1"
        stream.side_effect = ConnectionError("lost connection")
        with self.assertRaises(ConnectionError):
            await client.attach_slurm("123", ["hostname"])
        stream.assert_awaited_once()
        self.assertIn('-u "$USER"', client.read.await_args.args[0])
