"""Command-line interface for the Pazuzu gateway."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import signal
import stat
import sys
from pathlib import Path

from .client import PazuzuClient
from .errors import PazuzuError
from .gateway import (
    GatewayServer,
    call_gateway,
    default_control_path,
    default_socket_path,
)
from .launchd import (
    install_bridge,
    install_services,
    remove_bridge,
    service_status,
    uninstall_services,
)
from .shell import require_interactive_terminal, run_shell
from .ssh import OpenSshSupervisor, SshSettings
from .transport import DEFAULT_MAX_SESSIONS, SshAttachment, run_bridge


def _path(value: str) -> Path:
    return Path(value).expanduser().resolve()


def _socket_default() -> Path:
    return _path(os.environ.get("PAZUZU_SOCKET", str(default_socket_path())))


def _control_default() -> Path:
    return _path(os.environ.get("PAZUZU_CONTROL_PATH", str(default_control_path())))


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pazuzu", description="supervise one resilient OpenSSH connection"
    )
    subparsers = parser.add_subparsers(dest="operation", required=True)

    attach = subparsers.add_parser("attach", help="run a foreground step in a running job")
    attach.add_argument("--socket", type=_path, default=_socket_default())
    attach.add_argument("job_id")
    attach.add_argument("argv", nargs=argparse.REMAINDER)

    codex = subparsers.add_parser("codex", help="manage a CPU session for Codex over SSH")
    codex.add_argument("--socket", type=_path, default=_socket_default())
    actions = codex.add_subparsers(dest="action", required=True)
    up = actions.add_parser("up", help="reuse or request one CPU job and manage its Mac relay")
    up.add_argument("--hours", type=int, required=True, help="whole hours for a new job only")
    up.add_argument("--memory-gb", type=int, default=2, help="GiB for a new job only (default: 2)")
    up.add_argument("--partition", default="cpu")
    up.add_argument("--python", help="absolute remote uv Python path (defaults to last relay)")
    start = actions.add_parser("start", help="request one CPU worker")
    start.add_argument("--partition", required=True)
    start.add_argument("--time-limit", default="00:30:00")
    actions.add_parser("status", help="show the current allocation")
    launcher = actions.add_parser("launcher", help="install or remove the Slurm login launcher")
    launcher.add_argument("mode", choices=("install", "remove"))
    launcher.add_argument("target", help="exact target of the original Codex symlink")
    launcher.add_argument("--previous", help="SHA-256 of the installed launcher to upgrade")
    for name in ("manage", "serve"):
        relay = actions.add_parser(name, help="manage a relay for one existing Codex job")
        relay.add_argument("job_id")
        relay.add_argument("python", help="absolute remote Python interpreter from uv")
    proxy = actions.add_parser("proxy", help="forward OpenSSH stdio to the allocated worker")
    proxy.add_argument("job_id", nargs="?")
    proxy.add_argument("worker", nargs="?")
    actions.add_parser("host-key", help="return the active worker key for OpenSSH")

    serve = subparsers.add_parser("serve", help="run the local connection gateway")
    serve.add_argument("--host", default=os.environ.get("PAZUZU_HOST"), required=False)
    serve.add_argument("--socket", type=_path, default=_socket_default())
    serve.add_argument("--control-path", type=_path, default=_control_default())
    serve.add_argument("--ssh", default=os.environ.get("PAZUZU_SSH", "/usr/bin/ssh"))
    serve.add_argument(
        "--max-sessions",
        type=int,
        default=DEFAULT_MAX_SESSIONS,
        help="SSH channels Pazuzu may hold at once: bridges, commands, transfers, and probes",
    )
    serve.add_argument("--connect-timeout", type=float, default=60.0,
                       help="seconds for the SSH handshake before Pazuzu tries again")
    serve.add_argument("--signin-timeout", type=float, default=300.0,
                       help="seconds to wait once the provider asks a person to sign in")
    serve.add_argument("--standby", action="store_true",
                       help="keep a second signed-in connection ready to replace a lost one")
    serve.add_argument("--warm-sessions", type=int, choices=(0, 1, 2), default=0,
                       help="prepare single-use Bash channels for commands")
    serve.add_argument("--probe-interval", type=float, default=60.0)
    serve.add_argument("--probe-timeout", type=float, default=30.0)
    serve.add_argument(
        "--probe-failures",
        type=int,
        default=3,
        help="consecutive failed probes before a still-answering master is replaced",
    )

    for name in ("status", "reconnect", "stop"):
        command = subparsers.add_parser(name)
        command.add_argument("--socket", type=_path, default=_socket_default())
        if name == "status":
            command.add_argument("--probe", action="store_true")
        if name == "reconnect":
            command.add_argument(
                "--force",
                action="store_true",
                help="replace the connection even when it is healthy; drops running work",
            )

    execute = subparsers.add_parser("exec", help="run one command through the gateway")
    execute.add_argument("--socket", type=_path, default=_socket_default())
    execute.add_argument("--timeout", type=float, default=120.0)
    execute.add_argument(
        "--retry-safe",
        action="store_true",
        help="allow one replay after repair, and stop the remote command after its deadline; "
        "only for idempotent operations",
    )
    execute.add_argument(
        "-n",
        "--no-stdin",
        action="store_true",
        help="send no standard input, like ssh -n",
    )
    execute.add_argument("command", nargs=argparse.REMAINDER)
    batch = subparsers.add_parser("batch", help="run related commands in order on one channel")
    batch.add_argument("--socket", type=_path, default=_socket_default())
    batch.add_argument("--timeout", type=float, default=120.0)
    batch.add_argument("commands", nargs="+", help="quote each command separately")

    bridge = subparsers.add_parser(
        "bridge", help="forward one loopback port and run its remote service"
    )
    bridge.add_argument("--host", default=os.environ.get("PAZUZU_HOST"), required=False)
    bridge.add_argument("--control-path", type=_path, default=_control_default())
    bridge.add_argument("--ssh", default=os.environ.get("PAZUZU_SSH", "/usr/bin/ssh"))
    bridge.add_argument("--max-sessions", type=int, default=DEFAULT_MAX_SESSIONS)
    bridge.add_argument("--listen-host", default="127.0.0.1")
    bridge.add_argument("--listen-port", type=int, required=True)
    bridge.add_argument("--remote-host", default="127.0.0.1")
    bridge.add_argument("--remote-port", type=int, required=True)
    bridge.add_argument("remote_command", nargs=argparse.REMAINDER)

    shell = subparsers.add_parser(
        "shell", help="attach an interactive terminal to a persistent remote tmux session"
    )
    shell.add_argument("--socket", type=_path, default=_socket_default())
    shell.add_argument("--session", default="pazuzu")

    copy = subparsers.add_parser(
        "cp", help="copy files through the gateway-owned SSH connection"
    )
    copy.add_argument("--socket", type=_path, default=_socket_default())
    copy.add_argument("--scp", default=os.environ.get("PAZUZU_SCP", "/usr/bin/scp"))
    copy.add_argument("--timeout", type=float, default=600.0)
    copy.add_argument("transfer_arguments", nargs=argparse.REMAINDER)

    rsync = subparsers.add_parser(
        "rsync", help="synchronize files through the gateway-owned SSH connection"
    )
    rsync.add_argument("--socket", type=_path, default=_socket_default())
    rsync.add_argument("--rsync", default=os.environ.get("PAZUZU_RSYNC", "/usr/bin/rsync"))
    rsync.add_argument("--timeout", type=float, default=600.0)
    rsync.add_argument("transfer_arguments", nargs=argparse.REMAINDER)

    service = subparsers.add_parser("service", help="manage auto-restarting macOS services")
    service_commands = service.add_subparsers(dest="service_operation", required=True)
    install = service_commands.add_parser("install")
    install.add_argument("--host", default=os.environ.get("PAZUZU_HOST"), required=False)
    install.add_argument("--with-mcp", action="store_true")
    install.add_argument("--mcp-port", type=int, default=8767)
    install.add_argument("--max-sessions", type=int, default=DEFAULT_MAX_SESSIONS)
    install.add_argument("--warm-sessions", type=int, choices=(0, 1, 2), default=0)
    install.add_argument("--connect-timeout", type=float)
    install.add_argument("--signin-timeout", type=float)
    install.add_argument("--standby", action="store_true")
    install_bridge_command = service_commands.add_parser(
        "install-bridge", help="install an auto-restarting generic service bridge"
    )
    install_bridge_command.add_argument("name")
    install_bridge_command.add_argument("--listen-host", default="127.0.0.1")
    install_bridge_command.add_argument("--listen-port", type=int, required=True)
    install_bridge_command.add_argument("--remote-host", default="127.0.0.1")
    install_bridge_command.add_argument("--remote-port", type=int, required=True)
    install_bridge_command.add_argument("remote_command", nargs="+")
    remove_bridge_command = service_commands.add_parser("remove-bridge")
    remove_bridge_command.add_argument("name")
    service_commands.add_parser("status")
    service_commands.add_parser("uninstall")
    return parser


async def _serve(arguments: argparse.Namespace) -> None:
    if not arguments.host:
        raise ValueError("set --host or PAZUZU_HOST")
    settings = SshSettings(
        host=arguments.host,
        control_path=arguments.control_path,
        ssh_binary=arguments.ssh,
        connect_timeout=arguments.connect_timeout,
        signin_timeout=arguments.signin_timeout,
        standby=arguments.standby,
        warm_sessions=arguments.warm_sessions,
        probe_interval=arguments.probe_interval,
        probe_timeout=arguments.probe_timeout,
        probe_failures=arguments.probe_failures,
        max_sessions=arguments.max_sessions,
    )
    gateway = GatewayServer(OpenSshSupervisor(settings), arguments.socket)
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGINT, gateway.request_stop, False)
    loop.add_signal_handler(signal.SIGTERM, gateway.request_stop, True)
    await gateway.serve()


def _remote_command(arguments: list[str]) -> str:
    remaining = arguments[1:] if arguments[:1] == ["--"] else arguments
    if not remaining:
        raise ValueError("provide a remote command after 'pazuzu exec --'")
    return " ".join(remaining)


def _read_stdin() -> bytes:
    # A terminal, or a socket inherited from a supervisor or agent harness, is not
    # input for the remote command, and a socket may never reach EOF. Pipes and file
    # redirections are read to EOF.
    if sys.stdin.isatty() or stat.S_ISSOCK(os.fstat(sys.stdin.fileno()).st_mode):
        return b""
    content = sys.stdin.buffer.read(4 * 1024 * 1024 + 1)
    if len(content) > 4 * 1024 * 1024:
        raise ValueError("standard input exceeds the 4 MiB gateway limit")
    return content


async def _run(arguments: argparse.Namespace) -> int:
    if arguments.operation == "attach":
        return await PazuzuClient(arguments.socket).attach_slurm(arguments.job_id, arguments.argv)
    if arguments.operation == "codex":
        from .codex import allocation, proxy_worker, start_session, worker_key

        client = PazuzuClient(arguments.socket)
        if arguments.action == "up":
            from .codex import up

            result = await up(client, arguments.hours, arguments.partition, arguments.python,
                              memory_gb=arguments.memory_gb)
            print(json.dumps(result, indent=2))
            return 0
        if arguments.action in {"manage", "serve"}:
            from .codex_service import supervise
            from .launchd import install_codex

            if not Path(arguments.python).is_absolute():
                raise ValueError("Provide an absolute remote Python path.")
            if arguments.action == "serve":
                return await supervise(client, arguments.job_id, arguments.python)
            print(install_codex(arguments.job_id, arguments.python))
            return 0
        if arguments.action == "launcher":
            from .codex_launcher import configure_launcher

            await configure_launcher(client, arguments.target, remove=arguments.mode == "remove",
                                     previous=arguments.previous)
            return 0
        if arguments.action == "host-key":
            print(await worker_key(client))
            return 0
        if arguments.action == "proxy":
            return await proxy_worker(client, arguments.job_id, arguments.worker)
        if arguments.action == "start":
            handle = await start_session(client, arguments.partition, arguments.time_limit)
            print(json.dumps(handle.as_dict(), indent=2))
        else:
            print(json.dumps(await allocation(client), indent=2))
        return 0
    if arguments.operation == "service":
        if arguments.service_operation == "install":
            if not arguments.host:
                raise ValueError("set --host or PAZUZU_HOST")
            if not 1 <= arguments.mcp_port <= 65535:
                raise ValueError("mcp-port must be between 1 and 65535")
            installed = install_services(
                arguments.host,
                mcp_port=arguments.mcp_port if arguments.with_mcp else None,
                max_sessions=arguments.max_sessions,
                warm_sessions=arguments.warm_sessions,
                connect_timeout=arguments.connect_timeout,
                signin_timeout=arguments.signin_timeout,
                standby=arguments.standby,
            )
            print(json.dumps({"installed": [str(item) for item in installed]}, indent=2))
            return 0
        if arguments.service_operation == "install-bridge":
            target = install_bridge(
                arguments.name,
                _bridge_command(arguments.remote_command),
                listen_host=arguments.listen_host,
                listen_port=arguments.listen_port,
                remote_host=arguments.remote_host,
                remote_port=arguments.remote_port,
            )
            print(json.dumps({"installed": str(target)}, indent=2))
            return 0
        if arguments.service_operation == "remove-bridge":
            target = remove_bridge(arguments.name)
            print(json.dumps({"removed": None if target is None else str(target)}, indent=2))
            return 0
        if arguments.service_operation == "uninstall":
            removed = uninstall_services()
            print(json.dumps({"removed": [str(item) for item in removed]}, indent=2))
            return 0
        print(json.dumps(service_status(), indent=2, sort_keys=True))
        return 0
    if arguments.operation == "serve":
        await _serve(arguments)
        return 0
    if arguments.operation == "status":
        result = await call_gateway(
            arguments.socket, "status", {"probe": arguments.probe}, timeout=90.0
        )
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0 if result.get("connection") == "connected" else 1
    if arguments.operation == "reconnect":
        result = await call_gateway(
            arguments.socket, "reconnect", {"force": arguments.force}, timeout=140.0
        )
        print(json.dumps(result, indent=2, sort_keys=True))
        return 0
    if arguments.operation == "stop":
        result = await call_gateway(arguments.socket, "shutdown", timeout=10.0)
        print(json.dumps(result, separators=(",", ":")))
        return 0
    if arguments.operation in {"exec", "batch"}:
        client = PazuzuClient(arguments.socket)
        if arguments.operation == "batch":
            output = await client.batch(arguments.commands, timeout=arguments.timeout)
        else:
            run = client.read if arguments.retry_safe else client.run
            output = await run(
                _remote_command(arguments.command),
                stdin=b"" if arguments.no_stdin else _read_stdin(),
                timeout=arguments.timeout,
            )
        sys.stdout.write(output.stdout)
        sys.stderr.write(output.stderr)
        if output.stdout_truncated or output.stderr_truncated:
            print("pazuzu: remote output was truncated", file=sys.stderr)
        return output.exit_code
    if arguments.operation == "shell":
        require_interactive_terminal()

        async def get_attachment() -> SshAttachment:
            result = await call_gateway(arguments.socket, "shell_attachment", timeout=140.0)
            return SshAttachment.from_dict(result)

        async def reconnect() -> dict[str, object]:
            return await call_gateway(arguments.socket, "reconnect", timeout=140.0)

        async def status() -> dict[str, object]:
            return await call_gateway(arguments.socket, "status")

        return await run_shell(
            arguments.session,
            get_attachment=get_attachment,
            reconnect=reconnect,
            status=status,
            stderr=sys.stderr,
        )
    if arguments.operation in {"cp", "rsync"}:
        executable = arguments.scp if arguments.operation == "cp" else arguments.rsync
        result = await call_gateway(
            arguments.socket,
            "transfer",
            {
                "tool": arguments.operation,
                "executable": executable,
                "arguments": arguments.transfer_arguments,
                "timeout_seconds": arguments.timeout,
            },
            timeout=arguments.timeout + 30.0,
        )
        sys.stdout.write(str(result.get("stdout", "")))
        sys.stderr.write(str(result.get("stderr", "")))
        if result.get("stdout_truncated") or result.get("stderr_truncated"):
            print("pazuzu: transfer output was truncated", file=sys.stderr)
        return int(result["exit_code"])
    raise AssertionError("unreachable operation")


def _bridge_command(arguments: list[str]) -> list[str]:
    command = arguments[1:] if arguments[:1] == ["--"] else arguments
    if not command:
        raise ValueError("provide a remote command after '--'")
    return command


def _exec_bridge(arguments: argparse.Namespace) -> int:
    if not arguments.host:
        raise ValueError("set --host or PAZUZU_HOST")
    settings = SshSettings(
        host=arguments.host,
        control_path=arguments.control_path,
        ssh_binary=arguments.ssh,
        max_sessions=arguments.max_sessions,
    )
    return run_bridge(
        settings,
        listen_host=arguments.listen_host,
        listen_port=arguments.listen_port,
        remote_host=arguments.remote_host,
        remote_port=arguments.remote_port,
        remote_command=_bridge_command(arguments.remote_command),
    )


def main(argv: list[str] | None = None) -> int:
    """Run the Pazuzu CLI."""

    parser = _parser()
    arguments = parser.parse_args(argv)
    try:
        if arguments.operation == "bridge":
            return _exec_bridge(arguments)
        return asyncio.run(_run(arguments))
    except KeyboardInterrupt:
        return 130
    except (OSError, PazuzuError, RuntimeError, TypeError, ValueError) as exc:
        parser.exit(2, f"pazuzu: {exc}\n")


if __name__ == "__main__":
    raise SystemExit(main())
