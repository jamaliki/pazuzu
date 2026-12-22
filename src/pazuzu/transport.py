"""Own the raw OpenSSH ControlMaster and command channels."""

from __future__ import annotations

import asyncio
import contextlib
import os
import shlex
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .errors import CommandTimedOut, ConnectionUnavailable
from .lease import SessionBudget
from .process import ProcessResult, run_process
from .wake import SleepClock

# OpenSSH servers default to MaxSessions 10.  Eight leaves room for two
# interactive shells, which attach outside Pazuzu's budget.
DEFAULT_MAX_SESSIONS = 8
# The master's reply when the server, or a proxy in front of it, declines to
# open another channel.  The connection answered, so the master is alive.
SESSION_REFUSED = b"Session open refused by peer"
# Only the master reads the user's SSH configuration, because authentication
# lives there.  The gateway's clients of the master are fully described by
# Pazuzu and read none: evaluating the user's file also runs its `Match exec`
# commands.  ScaleFT's documented block makes each such client first call
# `sft resolve`, an HTTPS request, so even a local `-O check` waited on the
# network.  The clients also set no `ConnectTimeout`: OpenSSH applies it to a
# client's hello with the master, so a master too busy to answer in time looked
# like a failed one.  Pazuzu's own deadlines bound every client instead.
CLIENT_CONFIG = ("-F", "/dev/null")
# What a provider's proxy prints while a person signs in. The wait then depends
# on the person, so it gets its own, longer limit.
SIGN_IN_MARKERS = ("waiting on browser", "waiting on existing login process")
# How much of a failed probe's stderr is kept for `pazuzu status`.
PROBE_DETAIL_CHARS = 300


@dataclass(frozen=True)
class ProbeResult:
    """One probe's outcome; a ``failed`` probe also keeps OpenSSH's account of it.

    ``stderr`` is the last non-empty line, bounded and stripped of control
    characters.  The local client, the master, and the remote shell all write
    to it, so it is untrusted text to report, never to act on.
    """

    outcome: str
    exit_code: int | None = None
    stderr: str | None = None


def _untrusted_line(text: str) -> str:
    """Return the last non-empty line, printable and bounded, for reporting only."""

    line = next((item.strip() for item in reversed(text.splitlines()) if item.strip()), "")
    line = "".join(char if char.isprintable() else "\ufffd" for char in line)
    if len(line) > PROBE_DETAIL_CHARS:
        line = "..." + line[-(PROBE_DETAIL_CHARS - 3) :]
    return line


def _spawn_master(argv: list[str], log_handle: Any) -> subprocess.Popen[bytes]:
    return subprocess.Popen(
        argv,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=log_handle,
        start_new_session=True,
    )


def _master_owner_file(control_path: Path) -> Path:
    return control_path.with_suffix(control_path.suffix + ".owner")


def _write_master_owner(control_path: Path, pid: int) -> None:
    target = _master_owner_file(control_path)
    temporary = target.with_name(f".{target.name}.{pid}.tmp")
    try:
        with temporary.open("x", encoding="ascii") as handle:
            os.chmod(temporary, 0o600)
            handle.write(f"{pid}\n")
        os.replace(temporary, target)
    finally:
        temporary.unlink(missing_ok=True)


def _read_master_owner(control_path: Path) -> int | None:
    try:
        value = _master_owner_file(control_path).read_text(encoding="ascii").strip()
    except OSError:
        return None
    return int(value) if value.isascii() and value.isdecimal() and int(value) > 0 else None


def _is_recorded_master(settings: SshSettings, pid: int) -> bool:
    """Verify a receipt still identifies this exact session-leading master."""

    try:
        if os.getpgid(pid) != pid:
            return False
        result = subprocess.run(
            ["ps", "-ww", "-p", str(pid), "-o", "command="],
            check=False,
            capture_output=True,
            text=True,
            timeout=1.0,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    command = result.stdout.strip()
    return result.returncode == 0 and all(
        token in command
        for token in (
            settings.ssh_binary,
            " -N ",
            str(settings.control_path),
            "ControlMaster=yes",
            settings.host,
        )
    )


@dataclass(frozen=True)
class SshAttachment:
    """Snapshot describing one fail-closed client of the owned SSH master."""

    host: str
    ssh_binary: str
    control_path: Path
    generation: int

    def __post_init__(self) -> None:
        if not self.host or "\x00" in self.host:
            raise ValueError("attachment host must be non-empty and contain no NUL bytes")
        if not self.ssh_binary or "\x00" in self.ssh_binary:
            raise ValueError("attachment SSH executable must be non-empty and contain no NUL bytes")
        if not str(self.control_path) or "\x00" in str(self.control_path):
            raise ValueError("attachment control path must be non-empty and contain no NUL bytes")
        if (
            isinstance(self.generation, bool)
            or not isinstance(self.generation, int)
            or self.generation < 1
        ):
            raise ValueError("attachment generation must be a positive integer")

    def as_dict(self) -> dict[str, str | int]:
        """Return the narrow JSON representation exposed by the gateway."""

        return {
            "host": self.host,
            "ssh_binary": self.ssh_binary,
            "control_path": str(self.control_path),
            "generation": self.generation,
        }

    @classmethod
    def from_dict(cls, value: Mapping[str, object]) -> SshAttachment:
        """Parse a gateway response without accepting extra SSH configuration."""

        expected = {"host", "ssh_binary", "control_path", "generation"}
        if set(value) != expected:
            raise ValueError("invalid shell attachment descriptor fields")
        host = value["host"]
        ssh_binary = value["ssh_binary"]
        control_path = value["control_path"]
        generation = value["generation"]
        if not all(isinstance(item, str) for item in (host, ssh_binary, control_path)):
            raise TypeError("shell attachment paths and host must be strings")
        if not control_path:
            raise ValueError("shell attachment control path must not be empty")
        if isinstance(generation, bool) or not isinstance(generation, int):
            raise TypeError("shell attachment generation must be an integer")
        return cls(
            host=host,
            ssh_binary=ssh_binary,
            control_path=Path(control_path),
            generation=generation,
        )


# Kept for callers of the released interactive-shell API.
ShellAttachment = SshAttachment


@dataclass(frozen=True)
class SshSettings:
    """Configuration for one private OpenSSH master."""

    host: str
    control_path: Path
    ssh_binary: str = "/usr/bin/ssh"
    # Limits the handshake alone. A stalled one is abandoned and tried again.
    connect_timeout: float = 60.0
    # Replaces it once the provider waits for a person. Zero never waits.
    signin_timeout: float = 300.0
    # A busy login host can take tens of seconds to start a session while the
    # encrypted connection itself is fine, so a probe gets generous time and a
    # live master is replaced only after several consecutive failures.
    probe_timeout: float = 30.0
    probe_interval: float = 60.0
    probe_failures: int = 3
    # A local `-O check` that outlasts this is inconclusive, not a failure.
    control_timeout: float = 5.0
    keepalive_interval: int = 15
    keepalive_count: int = 3
    connection_attempts: int = 2
    max_sessions: int = DEFAULT_MAX_SESSIONS
    max_output_bytes: int = 1024 * 1024
    warm_sessions: int = 0
    # Keep a second authenticated master ready to replace a lost one.
    standby: bool = False

    def validate(self) -> None:
        if not self.host:
            raise ValueError("SSH host must not be empty")
        if not 2 <= self.max_sessions <= 64:
            raise ValueError("max_sessions must be between 2 and 64")
        if not 0 <= self.warm_sessions <= min(2, self.max_sessions - 2):
            raise ValueError("Reserve room for a probe and an ordinary command beside 0-2 spares.")
        if not 1 <= self.connection_attempts <= 5:
            raise ValueError("connection_attempts must be between 1 and 5")
        if not 1 <= self.probe_failures <= 10:
            raise ValueError("probe_failures must be between 1 and 10")
        if min(
            self.connect_timeout, self.probe_timeout, self.probe_interval, self.control_timeout
        ) <= 0:
            raise ValueError("SSH timeouts must be positive")
        if self.signin_timeout < 0:
            raise ValueError("signin_timeout must not be negative")
        # A standby adds ten characters to the path.
        if len(os.fsencode(self.control_path)) + 10 * self.standby > 100:
            raise ValueError("control socket path is too long; choose a path below 100 bytes")


class OpenSshTransport:
    """Manage one foreground master without deciding retry policy."""

    def __init__(self, settings: SshSettings, budget: SessionBudget | None = None) -> None:
        settings.validate()
        self.settings = settings
        self._master: subprocess.Popen[bytes] | None = None
        self._master_log: Any | None = None
        self._master_log_path: Path | None = None
        self._start_count = 0
        self.budget = budget or SessionBudget(settings.control_path, settings.max_sessions)

    async def start_master(self) -> None:
        control_path = self.settings.control_path
        control_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        control_path.unlink(missing_ok=True)
        self._start_count += 1
        log_path = control_path.with_suffix(
            control_path.suffix + f".g{self._start_count}.{os.getpid()}.{time.time_ns()}.log"
        )
        self._master_log_path = log_path
        self._master_log = log_path.open("ab")
        # The thread starts SSH even if this task is cancelled, so wait for the
        # process then. Without its handle nothing could ever stop it.
        spawn = asyncio.create_task(
            asyncio.to_thread(_spawn_master, self._master_argv(), self._master_log)
        )
        try:
            self._master = await asyncio.shield(spawn)
        except asyncio.CancelledError:
            with contextlib.suppress(OSError):
                self._master = await spawn
            await self._stop_owned_master()
            self._release_master_state()
            raise
        except OSError as exc:
            self._release_master_state()
            raise ConnectionUnavailable(f"could not launch OpenSSH master: {exc}") from exc
        try:
            _write_master_owner(control_path, self._master.pid)
        except OSError as exc:
            await self._stop_owned_master()
            self._release_master_state()
            raise ConnectionUnavailable(
                f"could not persist OpenSSH master ownership: {exc}"
            ) from exc
        try:
            await self._wait_until_ready()
        except BaseException:
            await self._stop_owned_master()
            self._release_master_state()
            raise

    async def stop_master(self) -> None:
        """Stop either the owned process or an adopted orphan."""

        if await self.control_check():
            await self._control_command("exit")
        await self._stop_owned_master()
        await self._stop_recorded_master()
        self._release_master_state()

    def _release_master_state(self) -> None:
        if self._master_log is not None:
            self._master_log.close()
            self._master_log = None
        self._master_log_path = None
        self.settings.control_path.unlink(missing_ok=True)
        _master_owner_file(self.settings.control_path).unlink(missing_ok=True)

    async def _stop_recorded_master(self) -> None:
        pid = _read_master_owner(self.settings.control_path)
        if pid is None or not await asyncio.to_thread(
            _is_recorded_master, self.settings, pid
        ):
            return
        with contextlib.suppress(ProcessLookupError):
            os.killpg(pid, signal.SIGTERM)
        for _ in range(20):
            if not await asyncio.to_thread(_is_recorded_master, self.settings, pid):
                return
            await asyncio.sleep(0.1)
        with contextlib.suppress(ProcessLookupError):
            os.killpg(pid, signal.SIGKILL)

    async def _stop_owned_master(self) -> None:
        process, self._master = self._master, None
        if process is not None:
            for _ in range(20):
                if process.poll() is not None:
                    break
                await asyncio.sleep(0.1)
            if process.poll() is None:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGTERM)
                for _ in range(20):
                    if process.poll() is not None:
                        break
                    await asyncio.sleep(0.1)
            if process.poll() is None:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGKILL)
            with contextlib.suppress(subprocess.TimeoutExpired):
                process.wait(timeout=1.0)

    def take_over(self, spare: OpenSshTransport) -> None:
        """Move another transport's live master to this control path.

        Clients name only the path, so renaming the listening socket is enough
        to send them to the new master.
        """

        process = spare._master
        if process is None:
            raise ConnectionUnavailable("the spare SSH master is gone")
        _write_master_owner(self.settings.control_path, process.pid)
        os.replace(spare.settings.control_path, self.settings.control_path)
        self._master, spare._master = process, None
        self._master_log, spare._master_log = spare._master_log, None
        self._master_log_path, spare._master_log_path = spare._master_log_path, None
        spare._release_master_state()

    def detach_master(self) -> None:
        """Leave the independent master alive for a replacement gateway."""

        if self._master_log is not None:
            self._master_log.close()
            self._master_log = None

    async def adopt_existing(self) -> bool:
        """Adopt a surviving private master only after a real session probe."""

        if not await self.control_check():
            return False
        return await self._probe_until_settled() == "ok"

    async def control_check(self) -> bool:
        """Check local master-process liveness without opening a connection."""

        return await self._control_answer() is True

    def master_exited(self) -> bool:
        """Check for local loss between probes without starting another SSH client."""

        if self._master is not None:
            return self._master.poll() is not None
        # An adopted master that began as a spare removes its original socket
        # when it exits, not this one, so ask for its process as well.
        return not self.settings.control_path.exists() or (
            _read_master_owner(self.settings.control_path) is not None
            and not self._master_running()
        )

    async def master_alive(self) -> bool:
        """Whether the master answers, or might and its process still runs.

        A starved machine can take longer than any fixed bound just to start
        `ssh -O check`: a macOS background job's subprocesses waited minutes
        while other work held the CPU.  Such a check says nothing about the
        master, and replacing it would cut every transfer and bridge it
        carries, so it counts as alive while its process runs.  OpenSSH
        keepalives still end a master whose far side stops answering.
        """

        answer = await self._control_answer()
        if answer is None:
            return self._master_running()
        return answer

    async def _control_answer(self) -> bool | None:
        """Ask the master over its socket; ``None`` when the check ran out of time."""

        if not self.settings.control_path.exists():
            return False
        try:
            result = await run_process(
                self._control_argv("check"),
                timeout=self.settings.control_timeout,
                output_limit=4096,
            )
        except TimeoutError:
            return None
        except OSError:
            return False
        return result.exit_code == 0

    def _master_running(self) -> bool:
        if self._master is not None:
            return self._master.poll() is None
        pid = _read_master_owner(self.settings.control_path)
        try:
            # An adopted master is still the session leader it was started as.
            return pid is not None and os.getpgid(pid) == pid
        except OSError:
            return False

    async def probe(self, timeout: float | None = None) -> ProbeResult:
        """Open one real session in the reserved probe slot.

        The outcome is ``ok``; ``slow`` when no session opened within the probe
        timeout; ``busy`` when the server answered but refused another channel;
        or ``failed``, which also carries OpenSSH's exit code and last stderr
        line.  Slow and busy are ambiguous: a busy login host and a proxy whose
        upstream has gone both look like this, so callers decide how many to
        tolerate.
        """

        timeout = timeout or self.settings.probe_timeout
        try:
            lease = await self.budget.probes().acquire_async(timeout=timeout)
        except TimeoutError:
            return ProbeResult("slow")
        try:
            result = await self.session("true", timeout=timeout)
        except CommandTimedOut:
            return ProbeResult("slow")
        except ConnectionUnavailable as exc:
            return ProbeResult("failed", stderr=_untrusted_line(str(exc)))
        finally:
            lease.release()
        if result.exit_code == 0:
            return ProbeResult("ok")
        if result.exit_code == 255 and SESSION_REFUSED in result.stderr:
            return ProbeResult("busy")
        return ProbeResult(
            "failed", result.exit_code, _untrusted_line(result.stderr.decode(errors="replace"))
        )

    async def _probe_until_settled(self) -> str:
        """Probe a master that answers locally, tolerating a busy remote host."""

        outcome = "failed"
        for _ in range(self.settings.probe_failures):
            self._raise_if_master_exited()
            outcome = (await self.probe()).outcome
            if outcome not in {"slow", "busy"}:
                break
        return outcome

    def session_argv(self, command: str) -> list[str]:
        """Build a command that can use only this gateway's master."""

        return [
            self.settings.ssh_binary,
            *CLIENT_CONFIG,
            "-T",
            "-S",
            str(self.settings.control_path),
            "-o",
            "ControlMaster=no",
            "-o",
            "ControlPersist=no",
            "-o",
            "ProxyCommand=/usr/bin/false",
            self.settings.host,
            command,
        ]

    async def session(
        self, command: str, *, stdin: bytes = b"", timeout: float
    ) -> ProcessResult:
        """Run one channel with direct SSH fallback explicitly disabled."""

        try:
            return await run_process(
                self.session_argv(command),
                stdin=stdin,
                timeout=timeout,
                output_limit=self.settings.max_output_bytes,
            )
        except TimeoutError as exc:
            raise CommandTimedOut(f"remote command exceeded its {timeout:g}s deadline") from exc
        except OSError as exc:
            raise ConnectionUnavailable(f"could not launch OpenSSH: {exc}") from exc

    async def _wait_until_ready(self) -> None:
        started, clock = time.monotonic(), SleepClock()
        limit, signing_in = self.settings.connect_timeout, False
        while not await self.control_check():
            self._raise_if_master_exited()
            if not signing_in and self._sign_in_pending():
                signing_in = True
                limit = self.settings.signin_timeout and max(limit, self.settings.signin_timeout)
            if time.monotonic() - started >= limit:
                raise ConnectionUnavailable(self._master_error("SSH master startup timed out"))
            # The far side gave up long ago. A browser may still be waiting.
            if clock.slept() and not signing_in:
                raise ConnectionUnavailable("the machine slept during the SSH handshake")
            await asyncio.sleep(0.1)
        # The master has authenticated. A slow first session on a busy host is
        # retried instead of discarding the connection and authenticating again.
        outcome = await self._probe_until_settled()
        if outcome == "ok":
            return
        reason = {
            "slow": f": no session opened within {self.settings.probe_timeout:g}s",
            "busy": ": the server refused another session",
        }.get(outcome, "")
        raise ConnectionUnavailable(self._master_error(f"session probe failed{reason}"))

    def _sign_in_pending(self) -> bool:
        detail = self._master_error("").lower()
        return any(marker in detail for marker in SIGN_IN_MARKERS)

    def _raise_if_master_exited(self) -> None:
        if self._master is not None and self._master.poll() is not None:
            raise ConnectionUnavailable(self._master_error("SSH master exited"))

    async def _control_command(self, operation: str) -> ProcessResult:
        try:
            return await run_process(
                self._control_argv(operation),
                timeout=self.settings.control_timeout,
                output_limit=4096,
            )
        except (OSError, TimeoutError):
            return ProcessResult(255, b"", b"control operation failed", False, False)

    def _control_argv(self, operation: str) -> list[str]:
        return [
            self.settings.ssh_binary,
            *CLIENT_CONFIG,
            "-S",
            str(self.settings.control_path),
            "-O",
            operation,
            self.settings.host,
        ]

    def _master_argv(self) -> list[str]:
        return [
            self.settings.ssh_binary,
            "-T",
            "-N",
            "-S",
            str(self.settings.control_path),
            "-o",
            "ControlMaster=yes",
            "-o",
            "ControlPersist=no",
            "-o",
            # Covers a sign-in too. `_wait_until_ready` ends a stalled handshake.
            f"ConnectTimeout={max(self.settings.connect_timeout, self.settings.signin_timeout) + 5:g}",
            "-o",
            "ConnectionAttempts=1",
            "-o",
            f"ServerAliveInterval={self.settings.keepalive_interval}",
            "-o",
            f"ServerAliveCountMax={self.settings.keepalive_count}",
            self.settings.host,
        ]

    def _master_error(self, prefix: str) -> str:
        log_path = self._master_log_path
        if log_path is None:
            log_path = self.settings.control_path.with_suffix(
                self.settings.control_path.suffix
                + f".g{self._start_count}.{os.getpid()}.{time.time_ns()}.log"
            )
        detail = ""
        with contextlib.suppress(OSError):
            detail = log_path.read_bytes()[-8000:].decode(errors="replace").strip()
        return f"{prefix}: {detail}" if detail else prefix


def _bridge_spec(
    settings: SshSettings,
    *,
    listen_host: str,
    listen_port: int,
    remote_host: str,
    remote_port: int,
) -> str:
    """Validate and serialize one loopback forwarding rule."""

    settings.validate()
    if not listen_host or not remote_host or any(
        "\x00" in value for value in (listen_host, remote_host)
    ):
        raise ValueError("bridge hosts must be non-empty and contain no NUL bytes")
    if not 1 <= listen_port <= 65535 or not 1 <= remote_port <= 65535:
        raise ValueError("bridge ports must be between 1 and 65535")
    return f"{listen_host}:{listen_port}:{remote_host}:{remote_port}"


def bridge_control_argv(
    settings: SshSettings,
    *,
    operation: str,
    listen_host: str,
    listen_port: int,
    remote_host: str,
    remote_port: int,
) -> list[str]:
    """Build a deterministic forward/cancel operation for Pazuzu's master."""

    if operation not in {"forward", "cancel"}:
        raise ValueError("bridge control operation must be forward or cancel")
    forward = _bridge_spec(
        settings,
        listen_host=listen_host,
        listen_port=listen_port,
        remote_host=remote_host,
        remote_port=remote_port,
    )
    return [
        settings.ssh_binary,
        *CLIENT_CONFIG,
        "-S",
        str(settings.control_path),
        "-o",
        "ControlMaster=no",
        "-o",
        "ProxyCommand=/usr/bin/false",
        "-o",
        "ExitOnForwardFailure=yes",
        "-O",
        operation,
        "-L",
        forward,
        settings.host,
    ]


def bridge_session_argv(
    settings: SshSettings,
    *,
    remote_port: int,
    remote_command: list[str],
) -> list[str]:
    """Build the service channel, with direct SSH fallback disabled."""

    settings.validate()
    if not 1 <= remote_port <= 65535:
        raise ValueError("bridge remote port must be between 1 and 65535")
    if not remote_command or any(not item or "\x00" in item for item in remote_command):
        raise ValueError("bridge remote command must contain non-empty arguments")
    lifecycle = (
        'command -v flock >/dev/null 2>&1 || { '
        'echo "pazuzu bridge: remote flock is required" >&2; exit 69; }; '
        'host=$(hostname) || exit 69; '
        'case "$host" in *[!A-Za-z0-9._-]*) exit 69;; esac; '
        'lock_root=${XDG_RUNTIME_DIR:-"$HOME/.cache"}/pazuzu/bridges; '
        'umask 077; mkdir -p "$lock_root" || exit 69; '
        f'exec 9>"$lock_root/bridge-$host-{remote_port}.lock" || exit 69; '
        'flock 9 || exit 69; child=; guard=; cleanup() { '
        '[ -z "$guard" ] || kill "$guard" 2>/dev/null; '
        '[ -z "$child" ] || kill -TERM "$child" 2>/dev/null; }; '
        "trap cleanup HUP INT TERM; exec 3<&0; "
        '"$@" </dev/null & child=$!; '
        '(IFS= read -r _ <&3 || kill -TERM "$child" 2>/dev/null) & guard=$!; '
        'wait "$child"; code=$?; '
        'kill "$guard" 2>/dev/null; wait "$guard" 2>/dev/null; exit "$code"'
    )
    wrapped_command = f"exec sh -c {shlex.quote(lifecycle)} pazuzu-bridge "
    wrapped_command += shlex.join(remote_command)
    return [
        settings.ssh_binary,
        *CLIENT_CONFIG,
        "-T",
        "-S",
        str(settings.control_path),
        "-o",
        "ControlMaster=no",
        "-o",
        "ControlPersist=no",
        "-o",
        "ProxyCommand=/usr/bin/false",
        settings.host,
        wrapped_command,
    ]


def _control_bridge(argv: list[str], *, required: bool) -> None:
    try:
        result = subprocess.run(
            argv,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            timeout=10.0,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        if required:
            raise ConnectionUnavailable(f"could not manage bridge forward: {exc}") from exc
        return
    if required and result.returncode != 0:
        detail = result.stdout[-4096:].decode(errors="replace").strip()
        raise ConnectionUnavailable(detail or "could not register bridge forward")


def _wait_for_retry(stop: threading.Event, delay: float, control_path: Path | None = None) -> bool:
    """Wait without delaying a requested bridge shutdown.

    With no master there is nothing to retry, so wait for the gateway to
    connect and then retry at once.
    """

    if control_path is None or control_path.exists():
        return stop.wait(delay)
    while not stop.wait(0.25):
        if control_path.exists():
            return False
    return True


def run_bridge(
    settings: SshSettings,
    *,
    listen_host: str,
    listen_port: int,
    remote_host: str,
    remote_port: int,
    remote_command: list[str],
) -> int:
    """Keep one forward and remote service alive across master reconnects."""

    control = {
        "listen_host": listen_host,
        "listen_port": listen_port,
        "remote_host": remote_host,
        "remote_port": remote_port,
    }
    cancel_argv = bridge_control_argv(settings, operation="cancel", **control)
    forward_argv = bridge_control_argv(settings, operation="forward", **control)
    session_argv = bridge_session_argv(
        settings,
        remote_port=remote_port,
        remote_command=remote_command,
    )
    # Bridges are long-lived clients of the master.  Each holds one session
    # lease for its lifetime from the slots that always leave the gateway room,
    # dividing the budget the running gateway published.
    bridge_pool = SessionBudget.published(settings.control_path, settings.max_sessions).bridges()

    stop = threading.Event()
    child: subprocess.Popen[bytes] | None = None
    forward_registered = False

    def relay_signal(_signum: int, _frame: object) -> None:
        stop.set()
        if child is not None and child.poll() is None and child.stdin is not None:
            child.stdin.close()

    previous = {
        signum: signal.signal(signum, relay_signal)
        for signum in (signal.SIGINT, signal.SIGTERM)
    }
    bridge_lease = None
    try:
        while bridge_lease is None:
            try:
                bridge_lease = bridge_pool.acquire(timeout=1.0)
            except TimeoutError:
                if stop.is_set():
                    return 0
        # A SIGKILL may have prevented a previous instance from cleaning up.
        _control_bridge(cancel_argv, required=False)
        delay = 1.0
        while not stop.is_set():
            try:
                _control_bridge(forward_argv, required=True)
            except ConnectionUnavailable as exc:
                print(
                    f"pazuzu bridge: {exc}; retrying in {delay:g}s",
                    file=sys.stderr,
                    flush=True,
                )
                offline = not settings.control_path.exists()
                if _wait_for_retry(stop, delay, settings.control_path):
                    return 0
                delay = 1.0 if offline else min(30.0, delay * 2.0)
                continue

            forward_registered = True
            started_at = time.monotonic()
            try:
                # The open stdin pipe is a lease. Its EOF makes the remote
                # wrapper stop the service when this channel disappears.
                child = subprocess.Popen(session_argv, stdin=subprocess.PIPE)
                exit_code = child.wait()
            finally:
                if child is not None and child.stdin is not None and not child.stdin.closed:
                    child.stdin.close()
                child = None
                _control_bridge(cancel_argv, required=False)
                forward_registered = False

            if stop.is_set():
                return 0
            if time.monotonic() - started_at >= 60.0:
                delay = 1.0
            print(
                f"pazuzu bridge: remote service exited with {exit_code}; "
                f"retrying in {delay:g}s",
                file=sys.stderr,
                flush=True,
            )
            offline = not settings.control_path.exists()
            if _wait_for_retry(stop, delay, settings.control_path):
                return 0
            delay = 1.0 if offline else min(30.0, delay * 2.0)
        return 0
    finally:
        if forward_registered:
            _control_bridge(cancel_argv, required=False)
        if bridge_lease is not None:
            bridge_lease.release()
        for signum, handler in previous.items():
            signal.signal(signum, handler)


__all__ = [
    "CLIENT_CONFIG",
    "DEFAULT_MAX_SESSIONS",
    "SESSION_REFUSED",
    "OpenSshTransport",
    "ProbeResult",
    "ShellAttachment",
    "SshAttachment",
    "SshSettings",
    "bridge_control_argv",
    "bridge_session_argv",
    "run_bridge",
]
