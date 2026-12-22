"""Install the local gateway and MCP adapter as macOS LaunchAgents."""

from __future__ import annotations

import contextlib
import os
import plistlib
import re
import socket
import subprocess
import sys
import time
from pathlib import Path

from .gateway import default_control_path, default_socket_path, default_state_dir

GATEWAY_LABEL = "science.jamali.pazuzu.gateway"
MCP_LABEL = "science.jamali.pazuzu.mcp"
BRIDGE_LABEL_PREFIX = "science.jamali.pazuzu.bridge."
BRIDGE_NAME = re.compile(r"[a-z0-9][a-z0-9-]{0,31}\Z")


def _domain() -> str:
    return f"gui/{os.getuid()}"


def _agent_path(label: str) -> Path:
    return Path.home() / "Library" / "LaunchAgents" / f"{label}.plist"


def _bridge_label(name: str) -> str:
    if not BRIDGE_NAME.fullmatch(name):
        raise ValueError("bridge name must be 1-32 lowercase letters, digits, or hyphens")
    return f"{BRIDGE_LABEL_PREFIX}{name}"


def _executable(name: str) -> Path:
    candidate = Path(sys.argv[0]).resolve().with_name(name)
    if not candidate.exists():
        raise RuntimeError(
            f"could not find {name!r} beside {Path(sys.argv[0]).resolve()}; "
            "install Pazuzu with `uv tool install '.[mcp]'` first"
        )
    return candidate


def _plist(
    label: str, arguments: list[str], log_name: str, *, process_type: str = "Standard"
) -> dict[str, object]:
    """Describe one agent.

    The gateway and MCP adapter must not be ``Background``: macOS then marks
    every socket they and their children open as background traffic, and TCP
    switches to LEDBAT, a scavenger congestion controller that throttles the
    shared SSH connection to a fraction of the link on a high-latency path.
    """

    state_dir = default_state_dir()
    state_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    state_dir.chmod(0o700)
    return {
        "Label": label,
        "ProgramArguments": arguments,
        "RunAtLoad": True,
        "KeepAlive": True,
        "ProcessType": process_type,
        "ThrottleInterval": 5,
        "Umask": 0o077,
        "StandardOutPath": str(state_dir / f"{log_name}.stdout.log"),
        "StandardErrorPath": str(state_dir / f"{log_name}.stderr.log"),
    }


def _write_plist(label: str, content: dict[str, object]) -> Path:
    target = _agent_path(label)
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_suffix(".tmp")
    with temporary.open("wb") as handle:
        plistlib.dump(content, handle, sort_keys=True)
    temporary.chmod(0o600)
    temporary.replace(target)
    return target


def _launchctl(*arguments: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ("/bin/launchctl", *arguments),
        check=check,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )


def _loaded(label: str) -> bool:
    return _launchctl("print", f"{_domain()}/{label}", check=False).returncode == 0


def _wait_until_unloaded(label: str, timeout: float = 5.0) -> None:
    """Wait for asynchronous launchd teardown before reusing a label."""

    deadline = time.monotonic() + timeout
    while _loaded(label):
        if time.monotonic() >= deadline:
            raise RuntimeError(f"launchd did not unload {label} within {timeout:g}s")
        time.sleep(0.05)


def _bootstrap(label: str, target: Path) -> None:
    """Tolerate launchd's brief EIO window after bootout."""

    failures: list[str] = []
    for attempt in range(5):
        result = _launchctl("bootstrap", _domain(), str(target), check=False)
        if result.returncode == 0 or _loaded(label):
            return
        failures.append(result.stdout.strip() or f"exit code {result.returncode}")
        time.sleep(0.2 * (attempt + 1))
    raise RuntimeError(f"could not load {label}: {failures[-1]}")


def _install(label: str, content: dict[str, object]) -> Path:
    target = _write_plist(label, content)
    _launchctl("bootout", f"{_domain()}/{label}", check=False)
    _wait_until_unloaded(label)
    _bootstrap(label, target)
    return target


def _configured_host() -> str | None:
    return _option(_program_arguments(GATEWAY_LABEL), "--host")


def _stop_detached_master(host: str | None) -> None:
    control_path = default_control_path()
    if host is None or not control_path.exists():
        return
    with contextlib.suppress(OSError, subprocess.TimeoutExpired):
        subprocess.run(
            (
                "/usr/bin/ssh",
                "-S",
                str(control_path),
                "-o",
                "ProxyCommand=/usr/bin/false",
                "-O",
                "exit",
                host,
            ),
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=5.0,
        )


def install_services(
    host: str, *, mcp_port: int | None = None, max_sessions: int | None = None,
    warm_sessions: int = 0, connect_timeout: float | None = None,
    signin_timeout: float | None = None, standby: bool = False,
) -> list[Path]:
    """Install an auto-restarting gateway and optional MCP adapter."""

    if sys.platform != "darwin":
        raise RuntimeError("LaunchAgent installation is available only on macOS")
    gateway_arguments = [
        str(_executable("pazuzu")),
        "serve",
        "--host",
        host,
        "--socket",
        str(default_socket_path()),
        "--control-path",
        str(default_control_path()),
    ]
    if max_sessions is not None:
        gateway_arguments += ["--max-sessions", str(max_sessions)]
    if warm_sessions:
        if not 1 <= warm_sessions <= 2 or (
            max_sessions is not None and warm_sessions + 2 > max_sessions
        ):
            raise ValueError("Allow room for one command and one probe beside the spares.")
        gateway_arguments += ["--warm-sessions", str(warm_sessions)]
    for flag, seconds in (
        ("--connect-timeout", connect_timeout), ("--signin-timeout", signin_timeout)
    ):
        if seconds is not None:
            if seconds <= 0:
                raise ValueError(f"{flag} must be positive")
            gateway_arguments += [flag, f"{seconds:g}"]
    if standby:
        gateway_arguments.append("--standby")
    installed = [_install(GATEWAY_LABEL, _plist(GATEWAY_LABEL, gateway_arguments, "gateway"))]
    if mcp_port is not None:
        mcp_arguments = [
            str(_executable("pazuzu-mcp")),
            "--socket",
            str(default_socket_path()),
            "--transport",
            "streamable-http",
            "--port",
            str(mcp_port),
        ]
        installed.append(_install(MCP_LABEL, _plist(MCP_LABEL, mcp_arguments, "mcp")))
    return installed


def install_bridge(
    name: str,
    remote_command: list[str],
    *,
    listen_host: str,
    listen_port: int,
    remote_host: str,
    remote_port: int,
) -> Path:
    """Install a generic service and port-forward channel over Pazuzu's master."""

    host = _configured_host()
    if not host:
        raise RuntimeError("install the Pazuzu gateway before installing a bridge")
    if not remote_command:
        raise ValueError("remote command must not be empty")
    label = _bridge_label(name)
    arguments = [
        str(_executable("pazuzu")),
        "bridge",
        "--host",
        host,
        "--control-path",
        str(default_control_path()),
        "--listen-host",
        listen_host,
        "--listen-port",
        str(listen_port),
        "--remote-host",
        remote_host,
        "--remote-port",
        str(remote_port),
        "--",
        *remote_command,
    ]
    # A bridge's own process only waits on its session; forwarded traffic is
    # carried by the gateway's master, so the bridge can stay in the background.
    return _install(
        label, _plist(label, arguments, f"bridge-{name}", process_type="Background")
    )


def codex_python() -> str | None:
    args = _program_arguments(_bridge_label("codex"))
    if len(args) == 5 and args[1:3] == ["codex", "serve"]:
        return args[4]
    return None


def install_codex(job_id: str, python: str) -> Path:
    """Restart on a crash, but stop when the allocation ends."""
    from .slurm import validate_job_id

    label = _bridge_label("codex")
    args = [str(_executable("pazuzu")), "codex", "serve", validate_job_id(job_id), python]
    if _program_arguments(label)[1:] == args[1:] and _loaded(label) and _ready(label):
        return _agent_path(label)
    content = _plist(label, args, "bridge-codex")
    content["KeepAlive"] = {"SuccessfulExit": False}
    return _install(label, content)


def remove_bridge(name: str) -> Path | None:
    """Unload and remove one named bridge."""

    label = _bridge_label(name)
    target = _agent_path(label)
    _launchctl("bootout", f"{_domain()}/{label}", check=False)
    _wait_until_unloaded(label)
    if not target.exists():
        return None
    target.unlink()
    return target


def _bridge_labels() -> list[str]:
    directory = Path.home() / "Library" / "LaunchAgents"
    return [target.stem for target in sorted(directory.glob(f"{BRIDGE_LABEL_PREFIX}*.plist"))]


def _program_arguments(label: str) -> list[str]:
    try:
        with _agent_path(label).open("rb") as handle:
            arguments = plistlib.load(handle).get("ProgramArguments", [])
    except (OSError, plistlib.InvalidFileException):
        return []
    return [str(item) for item in arguments] if isinstance(arguments, list) else []


def _option(arguments: list[str], name: str) -> str | None:
    try:
        return arguments[arguments.index(name) + 1]
    except (ValueError, IndexError):
        return None


def _unix_listener_ready(target: Path) -> bool:
    try:
        with socket.socket(socket.AF_UNIX) as client:
            client.settimeout(0.2)
            client.connect(str(target))
    except OSError:
        return False
    return True


def _tcp_listener_ready(host: str, port: str | None) -> bool:
    try:
        numeric_port = int(port or "")
        connect_host = "127.0.0.1" if host in {"0.0.0.0", "::"} else host
        with socket.create_connection((connect_host, numeric_port), timeout=0.2):
            return True
    except (OSError, ValueError):
        return False


def _ready(label: str) -> bool:
    if label == _bridge_label("codex") and "serve" in _program_arguments(label):
        return _unix_listener_ready(default_state_dir() / "codex.sock")
    if label == GATEWAY_LABEL:
        return _unix_listener_ready(default_socket_path())
    arguments = _program_arguments(label)
    if label == MCP_LABEL:
        return _tcp_listener_ready("127.0.0.1", _option(arguments, "--port"))
    return _tcp_listener_ready(
        _option(arguments, "--listen-host") or "127.0.0.1",
        _option(arguments, "--listen-port"),
    )


def uninstall_services() -> list[Path]:
    """Unload and remove Pazuzu's LaunchAgents, leaving no daemon running."""

    host = _configured_host()
    removed: list[Path] = []
    for label in (*_bridge_labels(), MCP_LABEL, GATEWAY_LABEL):
        target = _agent_path(label)
        _launchctl("bootout", f"{_domain()}/{label}", check=False)
        _wait_until_unloaded(label)
        if target.exists():
            target.unlink()
            removed.append(target)
    _stop_detached_master(host)
    return removed


def service_status() -> dict[str, str]:
    """Report whether each managed service is loaded and actually reachable."""

    statuses: dict[str, str] = {}
    for label in (GATEWAY_LABEL, MCP_LABEL, *_bridge_labels()):
        loaded = _loaded(label)
        statuses[label] = "ready" if loaded and _ready(label) else "waiting" if loaded else "not_loaded"
    return statuses


__all__ = [
    "install_bridge",
    "install_services",
    "remove_bridge",
    "service_status",
    "uninstall_services",
]
