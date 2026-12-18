import hashlib
import os
import shlex
import subprocess
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

from pazuzu.codex_launcher import configure_launcher, launcher
from pazuzu.errors import PazuzuError


class InstallerTests(unittest.IsolatedAsyncioTestCase):
    async def test_round_trip(self):
        with tempfile.TemporaryDirectory() as root:
            link = Path(root) / ".local/bin/codex"
            link.parent.mkdir(parents=True)
            link.symlink_to("/bin/echo")

            def run(command, *, stdin, timeout):
                proc = subprocess.run(
                    shlex.split(command), input=stdin, text=True, timeout=timeout,
                    env={"HOME": root, "PATH": "/usr/bin:/bin"}, check=False,
                )
                return SimpleNamespace(exit_code=proc.returncode)

            client = SimpleNamespace(run=AsyncMock(side_effect=run))
            with self.assertRaises(PazuzuError):
                await configure_launcher(client, "/bin/false", remove=False)
            await configure_launcher(client, "/bin/echo", remove=False)
            self.assertEqual(link.read_text(), launcher())
            link.write_text("old launcher")
            with self.assertRaises(PazuzuError):
                await configure_launcher(client, "/bin/echo", remove=False, previous="0" * 64)
            self.assertEqual(link.read_text(), "old launcher")
            digest = hashlib.sha256(link.read_bytes()).hexdigest()
            await configure_launcher(client, "/bin/echo", remove=False, previous=digest)
            self.assertEqual(link.read_text(), launcher())
            await configure_launcher(client, "/bin/echo", remove=True)
            self.assertEqual(str(link.readlink()), "/bin/echo")


class LauncherTests(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.home = Path(root.name)
        bin_dir = self.home / ".local/bin"
        bin_dir.mkdir(parents=True)
        (bin_dir / "codex.pazuzu-original").symlink_to("/bin/echo")
        for name, command in (("squeue", 'echo "$ROWS"'), ("srun", 'printf "%s\\n" "$@"')):
            tool = self.home / name
            tool.write_text("#!/bin/bash\n" + command + "\n")
            tool.chmod(0o700)

    def invoke(self, rows, *args, **extra):
        return subprocess.run(
            ["/bin/bash", "-s", "--", *args], input=launcher(), text=True, capture_output=True,
            check=False,
            env={"HOME": str(self.home), "USER": "tester", "PATH": str(self.home) + os.pathsep
                 + "/usr/bin:/bin", "ROWS": rows, **extra},
        )

    def test_fail_closed(self):
        for rows in ("", "1|PENDING|", "1|RUNNING|cpu-1\n2|RUNNING|cpu-2"):
            self.assertNotEqual(self.invoke(rows, "app-server").returncode, 0)

    def test_step(self):
        result = self.invoke("1|RUNNING|cpu-1", "app-server", "a b")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("--jobid=1", result.stdout.splitlines())
        self.assertIn("--overlap", result.stdout.splitlines())
        self.assertIn("--cpus-per-task=1", result.stdout.splitlines())
        self.assertNotIn("--unbuffered", result.stdout.splitlines())
        self.assertEqual(result.stdout.splitlines()[-2:], ["app-server", "a b"])

    def test_desktop_proxy_uses_no_new_step(self):
        route = launcher().split("row=$(squeue")[0]
        self.assertIn("app-server proxy", route)
        self.assertIn("exec socat STDIO UNIX-CONNECT:", route)
        self.assertNotIn("srun", route)

    def test_existing_job_and_version(self):
        self.assertEqual(self.invoke("", "app-server", SLURM_JOB_ID="1").stdout, "app-server\n")
        self.assertEqual(self.invoke("", "--version").stdout, "--version\n")
