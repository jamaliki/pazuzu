from __future__ import annotations

import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from pazuzu import launchd
from pazuzu.cli import _parser
from pazuzu.transport import (
    SshSettings,
    _wait_for_retry,
    bridge_control_argv,
    bridge_session_argv,
    run_bridge,
)


class BridgeTests(unittest.TestCase):
    def test_install_parser_accepts_options_after_the_bridge_name(self) -> None:
        arguments = _parser().parse_args(
            [
                "service",
                "install-bridge",
                "queue",
                "--listen-port",
                "8766",
                "--remote-port",
                "18766",
                "--",
                "/remote/bin/server",
                "--flag",
            ]
        )

        self.assertEqual("queue", arguments.name)
        self.assertEqual(8766, arguments.listen_port)
        self.assertEqual(["/remote/bin/server", "--flag"], arguments.remote_command)

    def test_bridge_reuses_the_master_without_direct_fallback(self) -> None:
        settings = SshSettings(host="example-host", control_path=Path("/tmp/pazuzu.ctl"))
        control = bridge_control_argv(
            settings,
            operation="forward",
            listen_host="127.0.0.1",
            listen_port=8766,
            remote_host="127.0.0.1",
            remote_port=18766,
        )
        session = bridge_session_argv(
            settings,
            remote_port=18766,
            remote_command=["/remote/bin/server", "--name", "value with spaces"],
        )

        self.assertEqual("/usr/bin/ssh", control[0])
        self.assertIn("ProxyCommand=/usr/bin/false", control)
        self.assertIn("ExitOnForwardFailure=yes", control)
        self.assertIn("127.0.0.1:8766:127.0.0.1:18766", control)
        self.assertEqual("forward", control[control.index("-O") + 1])
        self.assertEqual("example-host", session[-2])
        self.assertIn("exec sh -c", session[-1])
        self.assertIn("exec 3<&0", session[-1])
        self.assertIn("read -r _ <&3", session[-1])
        self.assertIn("flock 9", session[-1])
        self.assertIn("-$host-18766.lock", session[-1])
        self.assertIn("pazuzu-bridge /remote/bin/server --name 'value with spaces'", session[-1])

    @mock.patch("pazuzu.transport._wait_for_retry", return_value=True)
    @mock.patch("pazuzu.transport.signal.signal")
    @mock.patch("pazuzu.transport.subprocess.Popen")
    @mock.patch("pazuzu.transport.subprocess.run")
    def test_bridge_cleans_stale_and_final_forwards(
        self,
        run: mock.Mock,
        popen: mock.Mock,
        _signal: mock.Mock,
        _wait: mock.Mock,
    ) -> None:
        run.return_value = mock.Mock(returncode=0, stdout=b"")
        popen.return_value.wait.return_value = 17

        result = run_bridge(
            SshSettings(host="example-host", control_path=Path("/tmp/pazuzu.ctl")),
            listen_host="127.0.0.1",
            listen_port=8766,
            remote_host="127.0.0.1",
            remote_port=18766,
            remote_command=["/remote/bin/server"],
        )

        self.assertEqual(0, result)
        self.assertEqual(3, run.call_count)
        self.assertEqual(mock.call(mock.ANY, stdin=-1), popen.call_args)
        operations = [call.args[0][call.args[0].index("-O") + 1] for call in run.call_args_list]
        self.assertEqual(["cancel", "forward", "cancel"], operations)

    @mock.patch("pazuzu.transport._wait_for_retry", side_effect=[False, True])
    @mock.patch("pazuzu.transport.signal.signal")
    @mock.patch("pazuzu.transport.subprocess.Popen")
    @mock.patch("pazuzu.transport.subprocess.run")
    def test_bridge_waits_for_master_instead_of_exiting(
        self,
        run: mock.Mock,
        popen: mock.Mock,
        _signal: mock.Mock,
        wait: mock.Mock,
    ) -> None:
        run.side_effect = [
            mock.Mock(returncode=255, stdout=b"nothing to cancel"),
            mock.Mock(returncode=255, stdout=b"control socket missing"),
            mock.Mock(returncode=0, stdout=b""),
            mock.Mock(returncode=0, stdout=b""),
        ]
        popen.return_value.wait.return_value = 0

        result = run_bridge(
            SshSettings(host="example-host", control_path=Path("/tmp/pazuzu.ctl")),
            listen_host="127.0.0.1",
            listen_port=8766,
            remote_host="127.0.0.1",
            remote_port=18766,
            remote_command=["/remote/bin/server"],
        )

        self.assertEqual(0, result)
        self.assertEqual(2, wait.call_count)
        popen.assert_called_once()

    @mock.patch("pazuzu.transport._wait_for_retry", side_effect=[False, True])
    @mock.patch("pazuzu.transport.signal.signal")
    @mock.patch("pazuzu.transport.subprocess.Popen")
    @mock.patch("pazuzu.transport.subprocess.run")
    def test_bridge_reconnects_after_transport_channel_closes(
        self,
        run: mock.Mock,
        popen: mock.Mock,
        _signal: mock.Mock,
        wait: mock.Mock,
    ) -> None:
        run.return_value = mock.Mock(returncode=0, stdout=b"")
        first = mock.Mock()
        first.wait.return_value = 255
        second = mock.Mock()
        second.wait.return_value = 7
        popen.side_effect = [first, second]

        result = run_bridge(
            SshSettings(host="example-host", control_path=Path("/tmp/pazuzu.ctl")),
            listen_host="127.0.0.1",
            listen_port=8766,
            remote_host="127.0.0.1",
            remote_port=18766,
            remote_command=["/remote/bin/server"],
        )

        self.assertEqual(0, result)
        self.assertEqual(2, wait.call_count)
        self.assertEqual(2, popen.call_count)

    @mock.patch("pazuzu.transport.subprocess.Popen")
    @mock.patch("pazuzu.transport.subprocess.run")
    @mock.patch("pazuzu.transport._wait_for_retry", return_value=True)
    @mock.patch("pazuzu.transport.signal.signal")
    def test_bridge_does_not_start_service_while_forward_fails(
        self,
        _signal: mock.Mock,
        _wait: mock.Mock,
        run: mock.Mock,
        popen: mock.Mock,
    ) -> None:
        run.side_effect = [
            mock.Mock(returncode=255, stdout=b"nothing to cancel"),
            mock.Mock(returncode=255, stdout=b"forward refused"),
        ]

        result = run_bridge(
            SshSettings(host="example-host", control_path=Path("/tmp/pazuzu.ctl")),
            listen_host="127.0.0.1",
            listen_port=8766,
            remote_host="127.0.0.1",
            remote_port=18766,
            remote_command=["/remote/bin/server"],
        )

        self.assertEqual(0, result)
        popen.assert_not_called()

    @mock.patch("pazuzu.launchd._install")
    @mock.patch("pazuzu.launchd._executable", return_value=Path("/local/bin/pazuzu"))
    @mock.patch("pazuzu.launchd._configured_host", return_value="example-host")
    def test_launch_agent_uses_the_configured_gateway(
        self, _host: mock.Mock, _executable: mock.Mock, install: mock.Mock
    ) -> None:
        install.return_value = Path("bridge.plist")

        result = launchd.install_bridge(
            "queue",
            ["/remote/bin/server", "--port", "18766"],
            listen_host="127.0.0.1",
            listen_port=8766,
            remote_host="127.0.0.1",
            remote_port=18766,
        )

        self.assertEqual(Path("bridge.plist"), result)
        label, content = install.call_args.args
        self.assertEqual("science.jamali.pazuzu.bridge.queue", label)
        arguments = content["ProgramArguments"]
        self.assertEqual("example-host", arguments[arguments.index("--host") + 1])
        self.assertEqual(
            ["--", "/remote/bin/server", "--port", "18766"], arguments[-4:]
        )

    def test_a_bridge_retries_as_soon_as_the_gateway_reconnects(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            control = Path(root) / "ssh.ctl"
            timer = threading.Timer(0.3, control.touch)
            timer.start()
            started = time.monotonic()
            self.assertFalse(_wait_for_retry(threading.Event(), 30.0, control))
            self.assertLess(time.monotonic() - started, 5)
            timer.join()
            control.unlink()
            stop = threading.Event()
            stop.set()
            self.assertTrue(_wait_for_retry(stop, 30.0, control))

    def test_bridge_names_are_safe_launchd_suffixes(self) -> None:
        with self.assertRaisesRegex(ValueError, "lowercase"):
            launchd._bridge_label("Queue/One")


if __name__ == "__main__":
    unittest.main()
