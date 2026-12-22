"""Connection state, repair, and conservative replay policy."""

from __future__ import annotations

import asyncio
import contextlib
import json
import sys
import time
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import Any

from .errors import (
    CommandNotStarted,
    CommandTimedOut,
    ConnectionUnavailable,
    PazuzuError,
    UncertainExecution,
)
from .lease import SessionLeasePool
from .process import ProcessResult
from .standby import Standby
from .transfer import copy_argv, rsync_argv, run_transfer
from .transport import (
    SIGN_IN_MARKERS,
    OpenSshTransport,
    SshAttachment,
    SshSettings,
    _untrusted_line,
)
from .wake import NetworkWatch
from .warm import WarmPool, stop_after

AUTH_MARKERS = (
    "authentication failed",
    "authentication required",
    "certificate expired",
    "login required",
    "not logged in",
    "permission denied",
    *SIGN_IN_MARKERS,
)
# After a sleep or a change of network the old connection is probably dead, so
# a probe gets less time than on a host that is only busy.
WAKE_PROBE_SECONDS = 10.0


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds")


def _log(event: str, *, at: str | None = None, **fields: Any) -> None:
    """Write one line about the connection to stderr, which the LaunchAgent keeps.

    Status shows only the latest probe, so this is the record a post-mortem
    reads.  Values are JSON, so a line stays ASCII and never splits; callers
    pass only bounded values, and remote text only as ``_untrusted_line``
    returns it.  A log that cannot be written never breaks the connection.
    """

    values = " ".join(f"{key}={json.dumps(value)}" for key, value in fields.items())
    with contextlib.suppress(OSError, ValueError):
        print(f"{at or _now()} pazuzu gateway: {event} {values}", file=sys.stderr, flush=True)


def _bounded_backoff(failures: int) -> float:
    """Return a quiet reconnect delay, capped at one minute."""

    return min(60.0, 5.0 * (2 ** max(0, failures - 1)))


def classify_connection_failure(detail: str) -> str:
    """Separate actionable authentication failures from ordinary outages."""

    lowered = detail.lower()
    return "authentication_required" if any(item in lowered for item in AUTH_MARKERS) else "offline"


@dataclass(frozen=True)
class CommandResult:
    """Bounded result from one independent SSH command channel."""

    exit_code: int
    stdout: str
    stderr: str
    stdout_truncated: bool
    stderr_truncated: bool
    connection_generation: int
    replayed: bool = False

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


class _SessionSlots:
    """Admit gateway operations to the shared session budget in arrival order.

    The cross-process pool keeps the gateway and its bridges inside the
    budget.  Only the operation at the head of the local queue polls it, so
    operations start in the order they arrived instead of racing each other.
    """

    def __init__(self, pool: SessionLeasePool, warm: WarmPool) -> None:
        self._pool = pool
        self.warm = warm
        self._head = asyncio.Lock()
        self.active = 0
        self.waiting = 0

    @contextlib.asynccontextmanager
    async def hold(self, timeout: float):
        """Hold one session slot, waiting at most ``timeout`` seconds for it."""

        self.waiting += 1
        try:
            async with asyncio.timeout(timeout), self._head:
                try:
                    lease = self._pool.acquire(timeout=0)
                except TimeoutError:
                    self.warm.yield_capacity()
                    lease = await self._pool.acquire_async()
        except TimeoutError as exc:
            raise CommandNotStarted(
                f"no SSH session became free within {timeout:g}s; "
                f"{self.active} gateway operations hold the session budget"
            ) from exc
        finally:
            self.waiting -= 1
        self.active += 1
        try:
            yield
        finally:
            self.active -= 1
            lease.release()


class OpenSshSupervisor:
    """Probe, repair, and proactively reconnect one OpenSSH transport.

    Every command and transfer runs concurrently on its own channel, limited
    only by the session budget.  The repair lock guards connect and replace
    decisions alone; it is never held across an operation or while waiting for
    a session, so a long transfer delays nothing except work queued behind a
    full budget.  Health probes use a reserved slot, and concurrent callers
    share one probe instead of each opening another session.  While a transfer
    runs, slow probes never replace a master that still answers, and failed
    ones replace it only once they use up the probe budget.  Each failed
    probe and each replacement, with its reason, is logged to stderr.
    """

    def __init__(self, settings: SshSettings) -> None:
        self.settings = settings
        self.transport = OpenSshTransport(settings)
        self._repair_lock = asyncio.Lock()
        self._master_start: asyncio.Task[None] | None = None
        self._warm = WarmPool(self.transport)
        self._slots = _SessionSlots(self.transport.budget.operations(), self._warm)
        self._standby = Standby(settings, lambda: self._state == "connected")
        self._network = NetworkWatch()
        self._network_change: str | None = None
        self._probe_flight: tuple[int, asyncio.Task[str]] | None = None
        # Counts every attempt to adopt or replace a master, including failed
        # ones, so a check can tell that another caller already acted.
        self._repair_epoch = 0
        self._wake = asyncio.Event()
        self._maintainer: asyncio.Task[None] | None = None
        self._closed = False
        self._state = "offline"
        self._generation = 0
        self._connected_at: str | None = None
        self._last_success_at: str | None = None
        self._last_failure_at: str | None = None
        self._last_error: str | None = None
        self._failures = 0
        self._next_attempt = 0.0
        self._probe_failures = 0
        # Probes since the last good one that failed, rather than ran slow.
        self._failed_probes = 0
        self._last_probe: str | None = None
        self._last_probe_seconds: float | None = None
        self._last_probe_detail: dict[str, Any] | None = None
        self._transfers = 0

    @property
    def maintenance(self) -> asyncio.Task[None] | None:
        """The background maintenance task, which runs until ``close``."""

        return self._maintainer

    async def start(self) -> None:
        """Start proactive connection maintenance without blocking local startup."""

        if self._maintainer is None:
            # Bridges divide the session budget the way this gateway does.
            self.transport.budget.publish()
            self._maintainer = asyncio.create_task(self._maintain(), name="pazuzu-ssh")
            self._standby.start()

    async def close(self) -> None:
        """Stop maintenance and the owned master."""

        await self._stop_maintenance()
        async with self._repair_lock:
            await self.transport.stop_master()
            self._state = "stopped"

    async def detach(self) -> None:
        """Stop the gateway while preserving its authenticated master."""

        await self._stop_maintenance()
        self.transport.detach_master()
        self._state = "detached"

    async def execute(
        self,
        command: str,
        *,
        stdin: bytes = b"",
        timeout: float = 120.0,
        retry_safe: bool = False,
    ) -> CommandResult:
        """Execute once, replaying only an explicitly idempotent operation.

        Such an operation may also be stopped on the host after its deadline.
        Any other command keeps running there, because it may be half done.

        ``timeout`` covers waiting for a free session, connection setup, and
        the command itself.
        """

        if not command or "\x00" in command:
            raise ValueError("remote command must be a non-empty string without NUL bytes")
        if timeout <= 0:
            raise ValueError("command timeout must be positive")
        if retry_safe and self._warm.bash:
            command = stop_after(command, timeout)
        generation = self._generation
        try:
            result, generation = await self._run_session(command, stdin, timeout)
        except UncertainExecution:
            # A prepared channel died before the remote shell confirmed the
            # command. The next command should not find the same dead connection.
            await self._safe_repair_after_command(generation)
            if not retry_safe:
                raise
            return await self._replay_once(command, stdin, timeout)
        if result.exit_code != 255:
            return self._command_result(result, generation)
        if not await self._safe_repair_after_command(generation):
            return self._command_result(result, generation)
        if not retry_safe:
            raise UncertainExecution(
                "SSH lost the command channel after the remote command may have started; "
                "the command was not replayed"
            )
        return await self._replay_once(command, stdin, timeout)

    async def reconnect(self, *, force: bool = False) -> dict[str, Any]:
        """Repair immediately, bypassing backoff.

        A connected master is probed and kept when it is healthy, so in-flight
        commands, transfers, and bridges survive.  ``force`` replaces it anyway.
        """

        self._next_attempt = 0.0
        try:
            if force:
                await self._connect(force=True)
            else:
                await self._ensure_probed(respect_backoff=False)
        finally:
            self._wake.set()
        return await self.health(probe=False)

    async def connection_attachment(self) -> SshAttachment:
        """Return a probed snapshot for a direct client of the current master."""

        await self._ensure_probed()
        return self._attachment(self._generation)

    async def transfer(
        self,
        tool: str,
        arguments: list[str],
        *,
        executable: str,
        timeout: float,
    ) -> CommandResult:
        """Run one bounded transfer on its own channel within the session budget.

        Transfers are deliberately not replayed: an interrupted copy may have
        partially changed its destination.  The gateway owns the subprocess,
        so disconnecting clients and deadlines can terminate its whole process
        group instead of leaving an orphaned mux client behind.
        """

        if tool not in {"cp", "rsync"}:
            raise ValueError("transfer tool must be cp or rsync")
        if not executable or "\x00" in executable:
            raise ValueError("transfer executable must be non-empty and contain no NUL bytes")
        if timeout <= 0:
            raise ValueError("transfer timeout must be positive")
        # The command line does not depend on the generation, so reject invalid
        # arguments before waiting for a session or a connection.
        build = copy_argv if tool == "cp" else rsync_argv
        argv = build(self._attachment(max(1, self._generation)), arguments, executable=executable)
        async with self._operation(timeout) as (generation, remaining):
            self._transfers += 1
            try:
                result = await run_transfer(
                    argv, timeout=remaining, output_limit=self.settings.max_output_bytes
                )
            finally:
                self._transfers -= 1
        if result.exit_code == 255:
            await self._safe_repair_after_command(generation)
        return self._command_result(result, generation)

    async def shell_attachment(self) -> SshAttachment:
        """Return a probed master snapshot for an interactive client."""

        return await self.connection_attachment()

    async def health(self, *, probe: bool = False) -> dict[str, Any]:
        """Return bounded local and remote connection state."""

        session_healthy: bool | None = None
        if probe and self._state == "connected":
            with contextlib.suppress(ConnectionUnavailable):
                await self._repair_if_broken(self._generation)
            session_healthy = self._state == "connected" and not self._probe_failures
        retry_in = max(0.0, self._next_attempt - time.monotonic())
        return {
            "gateway": "running" if not self._closed else "stopped",
            "connection": self._state,
            "host": self.settings.host,
            "generation": self._generation,
            "session_healthy": session_healthy,
            "connected_at": self._connected_at,
            "last_success_at": self._last_success_at,
            "last_failure_at": self._last_failure_at,
            "last_error": self._last_error,
            "consecutive_failures": self._failures,
            "last_probe": self._last_probe,
            "probe_failures": self._probe_failures,
            "last_probe_seconds": self._last_probe_seconds,
            "last_probe_detail": (
                dict(self._last_probe_detail) if self._last_probe_detail else None
            ),
            "retry_in_seconds": round(retry_in, 1),
            "max_sessions": self.settings.max_sessions,
            "operations_active": self._slots.active,
            "operations_waiting": self._slots.waiting,
            "transfers_active": self._transfers,
            "warm_sessions": self.settings.warm_sessions,
            "warm_ready": len(self._warm.ready),
            "warm_hits": self._warm.hits,
            "warm_failures": self._warm.failures,
            "standby": self._standby.state,
        }

    def _attachment(self, generation: int) -> SshAttachment:
        return SshAttachment(
            host=self.settings.host,
            ssh_binary=self.settings.ssh_binary,
            control_path=self.settings.control_path,
            generation=generation,
        )

    @contextlib.asynccontextmanager
    async def _operation(self, timeout: float):
        """Hold a session slot on a connected master; yield its generation and time left.

        The caller's deadline covers queueing and connection setup, matching
        the client's own deadline, so the command gets only what remains.
        """

        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        async with self._slots.hold(timeout):
            expired = f"the {timeout:g}s deadline passed before the command could start"
            try:
                async with asyncio.timeout_at(deadline):
                    generation = await self._ensure_connected()
            except TimeoutError as exc:
                raise CommandNotStarted(expired) from exc
            remaining = deadline - loop.time()
            if remaining < 0.1:
                raise CommandNotStarted(expired)
            yield generation, remaining

    async def _run_session(
        self, command: str, stdin: bytes, timeout: float, *, prepared: bool = True
    ) -> tuple[ProcessResult, int]:
        if (
            prepared and self._warm.ready and self._state == "connected" and not self._probe_failures
            and not self._slots.waiting and not self.transport.master_exited()
        ):
            channel = self._warm.take()
            if channel is not None:
                generation = self._generation
                self._slots.active += 1
                self._warm.fill()
                try:
                    result = await channel.run(command, stdin, timeout, self.settings.max_output_bytes)
                    return result, generation
                finally:
                    self._slots.active -= 1
                    self._fill_spares()
        async with self._operation(timeout) as (generation, remaining):
            self._fill_spares()
            result = await self.transport.session(command, stdin=stdin, timeout=remaining)
        self._fill_spares()
        return result, generation

    def _fill_spares(self) -> None:
        if (
            self._state == "connected" and not self._closed and not self._slots.waiting
            and not self._probe_failures
        ):
            self._warm.fill()

    async def _maintain(self) -> None:
        while not self._closed:
            if self._state == "authentication_required":
                await self._wake.wait()
                self._wake.clear()
                continue
            if self._state != "connected":
                delay = max(0.0, self._next_attempt - time.monotonic())
            elif self._probe_failures:
                # Confirm or clear a failed probe quickly instead of a minute later.
                delay = min(self.settings.probe_interval, 10.0)
            else:
                delay = self.settings.probe_interval
            if await self._wait_for_wake(delay):
                # A manual reconnect already acted, or the gateway is closing;
                # reschedule from the new state instead of repeating its work.
                continue
            change, self._network_change = self._network_change, None
            try:
                if self._state == "connected" and not self.transport.master_exited():
                    if change is not None and not self._transfers:
                        await self._recheck(change)
                    else:
                        await self._repair_if_broken(self._generation)
                else:
                    await self._connect(force=False)
            except PazuzuError:
                # Failures are recorded in the connection state; maintenance must
                # outlive every one of them.
                pass

    async def _stop_maintenance(self) -> None:
        self._closed = True
        self._wake.set()
        task, self._maintainer = self._maintainer, None
        flight, self._probe_flight = self._probe_flight, None
        master_start, self._master_start = self._master_start, None
        for pending in (task, flight[1] if flight else None, master_start):
            if pending is not None and (pending is not master_start or not pending.done()):
                pending.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await pending
        await self._standby.close()
        await self._warm.clear()

    async def _wait_for_wake(self, timeout: float) -> bool:
        deadline = time.monotonic() + timeout
        while not self._wake.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            self._network_change = self._network.change()
            if self._network_change is not None:
                if self._state == "offline":
                    # The backoff was for the network this machine has left.
                    self._next_attempt = 0.0
                return False
            if self._state == "connected" and self.transport.master_exited():
                return False
            remaining = min(remaining, 1.0)
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(remaining):
                    await self._wake.wait()
        self._wake.clear()
        return True

    async def _ensure_probed(self, *, respect_backoff: bool = True) -> None:
        """Startup and adoption already probe each new generation."""

        previous = self._generation
        generation = await self._ensure_connected(respect_backoff=respect_backoff)
        if generation == previous:
            await self._check(generation)

    async def _ensure_connected(self, *, respect_backoff: bool = True) -> int:
        if self._state == "connected":
            alive = await self.transport.master_alive()
            # Another caller can start a repair during the local check.
            if alive and self._state == "connected":
                return self._generation
        await self._connect(force=False, respect_backoff=respect_backoff)
        return self._generation

    async def _connect(self, *, force: bool, respect_backoff: bool = True) -> None:
        generation = self._generation
        async with self._repair_lock:
            if self._master_start is not None and not self._master_start.done():
                await asyncio.shield(self._master_start)
                return
            if generation != self._generation and self._state == "connected":
                return
            if force:
                reason = "forced reconnect"
            elif self._state == "connected":
                if await self.transport.master_alive():
                    return
                reason = "master stopped answering"
            else:
                reason = f"connection {self._state}"
            if not force and respect_backoff and self._automatic_repair_blocked():
                raise ConnectionUnavailable(self._unavailable_message())
            if not force and self._generation == 0:
                self._repair_epoch += 1
                if await self.transport.adopt_existing():
                    self._generation += 1
                    self._record_connected()
                    return
                reason = "no master to adopt"
            await self._replace_master(reason)

    async def _recheck(self, change: str) -> None:
        """Probe at once instead of waiting up to a minute for keepalives to fail."""

        generation, epoch = self._generation, self._repair_epoch
        probe, _ = await asyncio.gather(
            self.transport.probe(WAKE_PROBE_SECONDS), self._standby.recheck()
        )
        if probe.outcome == "ok":
            self._last_success_at = _now()
        if probe.outcome in {"ok", "busy"}:
            return
        async with self._repair_lock:
            if (
                epoch == self._repair_epoch
                and generation == self._generation
                and self._state == "connected"
                and not self._transfers
            ):
                await self._replace_master(
                    f"{change}, and no session opened within {WAKE_PROBE_SECONDS:g}s"
                )

    async def _replace_master(self, reason: str) -> None:
        """Wait for one gateway-owned attempt, even if a client disconnects."""

        task = asyncio.create_task(self._start_replacement(reason), name="pazuzu-master")
        task.add_done_callback(self._observe_master_start)
        self._master_start = task
        await asyncio.shield(task)

    @staticmethod
    def _observe_master_start(task: asyncio.Task[None]) -> None:
        if not task.cancelled():
            task.exception()

    async def _start_replacement(self, reason: str) -> None:
        self._repair_epoch += 1
        self._state = "reconnecting"
        old_generation, started = self._generation, time.monotonic()
        await self._warm.clear()
        await self.transport.stop_master()
        if await self._use_standby():
            _log(
                "standby_used",
                generation=self._generation,
                old_generation=old_generation,
                seconds=round(time.monotonic() - started, 3),
                reason=reason,
            )
            return
        errors: list[str] = []
        for attempt in range(self.settings.connection_attempts):
            try:
                await self.transport.start_master()
                self._generation += 1
                self._record_connected()
                _log(
                    "master_replaced",
                    generation=self._generation,
                    old_generation=old_generation,
                    attempts=attempt + 1,
                    seconds=round(time.monotonic() - started, 3),
                    reason=reason,
                )
                return
            except (ConnectionUnavailable, CommandTimedOut) as exc:
                errors.append(str(exc))
                await self.transport.stop_master()
                if classify_connection_failure(str(exc)) == "authentication_required":
                    break
                if attempt + 1 < self.settings.connection_attempts:
                    await asyncio.sleep(min(2.0, 0.5 * (2**attempt)))
        detail = errors[-1] if errors else "unknown SSH startup failure"
        self._record_failure(detail)
        _log(
            "master_replace_failed",
            old_generation=old_generation,
            state=self._state,
            attempts=len(errors),
            seconds=round(time.monotonic() - started, 3),
            reason=reason,
            # The master's log may quote the server, so only its sanitised last line.
            error=_untrusted_line(detail),
        )
        raise ConnectionUnavailable(self._unavailable_message())

    async def _use_standby(self) -> bool:
        spare = await self._standby.take()
        if spare is None:
            return False
        try:
            self.transport.take_over(spare)
        except (OSError, ConnectionUnavailable):
            await spare.stop_master()
            return False
        self._generation += 1
        self._record_connected()
        return True

    async def _safe_repair_after_command(self, generation: int) -> bool:
        """Whether a command's exit 255 came from the connection rather than the command."""

        try:
            return await self._check(generation) != "healthy"
        except ConnectionUnavailable as exc:
            raise UncertainExecution(
                "SSH disconnected after the remote command may have started, "
                f"and automatic reconnection failed: {exc}"
            ) from exc

    async def _repair_if_broken(self, failed_generation: int) -> bool:
        return await self._check(failed_generation) == "replaced"

    async def _check(self, failed_generation: int) -> str:
        """Probe the master: ``healthy``, ``degraded`` (kept), or ``replaced``.

        A probe that times out, or that the server refuses, while the master's
        control socket still answers usually means a busy remote host or a full
        session limit: OpenSSH keepalives already guard the encrypted
        connection, and replacing it would drop every bridge and in-flight
        command and make that same host authenticate a new one.  Such a master
        is replaced only after ``probe_failures`` consecutive failures, which
        also covers a proxy whose upstream has silently gone.  While a transfer
        runs it is not replaced for slow probes at all: the probe's channel
        opens behind the upload on the same connection, so it is expected to be
        slow, and the master's keepalives still end a connection whose far side
        stops answering.  A master that no longer answers is replaced at once,
        and so is one that fails the session any other way unless a transfer
        runs.  A transfer is never replayed, so while one runs a failed probe
        counts against the same ``probe_failures`` budget instead: on a starved
        machine a probe has failed although its channel opened and closed
        normally.  A local check that merely runs out of time while the
        master's process runs is not an answer either way.

        The probe runs outside the repair lock in its own reserved slot, so it
        never waits for, or is mistaken for, ordinary work.  When several
        callers see the same failure, the first repairs and the rest accept its
        result: a failed repair raises instead of being repeated, leaving
        further attempts to backoff.
        """

        if failed_generation != self._generation and self._state == "connected":
            return "replaced"
        epoch = self._repair_epoch
        outcome = await self._probe() if self._state == "connected" else "failed"
        if outcome == "ok" and epoch == self._repair_epoch:
            return "healthy"
        async with self._repair_lock:
            # A command can fail after repair starts, so its check can share
            # the repair's epoch even though the command used the old master.
            if epoch != self._repair_epoch or failed_generation != self._generation:
                if self._state == "connected":
                    return "replaced"
                raise ConnectionUnavailable(self._unavailable_message())
            if self._master_start is not None and not self._master_start.done():
                await asyncio.shield(self._master_start)
                return "replaced"
            if outcome == "failed":
                # Only a real probe of the connected master; ``failed`` is also
                # what a check assumes when no master is connected.
                tolerated = (
                    self._state == "connected"
                    and self._transfers
                    and self._failed_probes < self.settings.probe_failures
                )
            else:
                tolerated = (
                    self._transfers or self._probe_failures < self.settings.probe_failures
                )
            if tolerated and await self.transport.master_alive():
                return "degraded"
            if self._state != "connected" and self._automatic_repair_blocked():
                raise ConnectionUnavailable(self._unavailable_message())
            await self._replace_master(self._replacement_reason(outcome, bool(tolerated)))
            return "replaced"

    def _replacement_reason(self, outcome: str, tolerated: bool) -> str:
        """Say why ``_check`` replaces the master, for the log."""

        if self._state != "connected":
            return f"connection {self._state}"
        if tolerated:
            return f"{outcome} probe, and the master stopped answering"
        if outcome == "failed" and not self._transfers:
            return "failed probe"
        if outcome == "failed":
            return f"probe budget used up: {self._failed_probes} failed during a transfer"
        return f"probe budget used up: {self._probe_failures} not ok, the last {outcome}"

    async def _probe(self) -> str:
        """Probe the current master once, sharing an in-flight probe with concurrent callers."""

        epoch = self._repair_epoch
        flight = self._probe_flight
        if flight is None or flight[0] != epoch or flight[1].done():
            task = asyncio.create_task(self._run_probe(epoch), name="pazuzu-probe")
            flight = self._probe_flight = (epoch, task)
        # A caller that gives up must not cancel the probe other callers await.
        return await asyncio.shield(flight[1])

    async def _run_probe(self, epoch: int) -> str:
        started = time.monotonic()
        probe = await self.transport.probe()
        # A probe that overlapped a repair says nothing about the new master.
        if epoch == self._repair_epoch:
            self._last_probe = probe.outcome
            self._last_probe_seconds = round(time.monotonic() - started, 3)
            if probe.outcome == "ok":
                self._probe_failures = 0
                self._failed_probes = 0
                self._last_probe_detail = None
                self._last_success_at = _now()
            else:
                self._probe_failures += 1
            if probe.outcome == "failed":
                self._failed_probes += 1
                # Kept until a probe succeeds, past the replacement it may
                # cause, so status can still say why the master was replaced.
                self._last_probe_detail = {
                    "at": _now(),
                    "generation": self._generation,
                    "seconds": self._last_probe_seconds,
                    "exit_code": probe.exit_code,
                    "stderr": probe.stderr,
                }
                _log("probe_failed", **self._last_probe_detail)
        return probe.outcome

    async def _replay_once(self, command: str, stdin: bytes, timeout: float) -> CommandResult:
        # Prepared channels may share the fault that made this replay necessary.
        try:
            replay, generation = await self._run_session(command, stdin, timeout, prepared=False)
            if replay.exit_code == 255 and await self._check(generation) != "healthy":
                raise ConnectionUnavailable(
                    "the idempotent command lost its connection again after one replay"
                )
        except PazuzuError as exc:
            # Whatever became of the replay, the first attempt may have started.
            exc.may_have_started = True
            raise
        return self._command_result(replay, generation, replayed=True)

    def _record_connected(self) -> None:
        timestamp = _now()
        self._state = "connected"
        self._connected_at = timestamp
        self._last_success_at = timestamp
        self._last_error = None
        self._failures = 0
        self._next_attempt = 0.0
        self._probe_failures = 0
        self._failed_probes = 0
        self._last_probe = None
        self._fill_spares()

    def _record_failure(self, detail: str) -> None:
        self._state = classify_connection_failure(detail)
        self._last_failure_at = _now()
        self._last_error = detail[-2000:]
        self._failures += 1
        self._next_attempt = (
            0.0
            if self._state == "authentication_required"
            else time.monotonic() + _bounded_backoff(self._failures)
        )
        # A foreground attempt may have failed while maintenance awaited a probe.
        self._wake.set()

    def _automatic_repair_blocked(self) -> bool:
        return self._state == "authentication_required" or time.monotonic() < self._next_attempt

    def _unavailable_message(self) -> str:
        detail = self._last_error or "SSH connection is unavailable"
        retry_in = max(0.0, self._next_attempt - time.monotonic())
        suffix = f"; automatic retry in {retry_in:.0f}s" if retry_in else ""
        if self._state == "authentication_required":
            suffix += "; reauthorise with the configured SSH provider, then run pazuzu reconnect"
        return f"{detail}{suffix}"

    @staticmethod
    def _command_result(
        result: ProcessResult, generation: int, *, replayed: bool = False
    ) -> CommandResult:
        return CommandResult(
            exit_code=result.exit_code,
            stdout=result.stdout.decode(errors="replace"),
            stderr=result.stderr.decode(errors="replace"),
            stdout_truncated=result.stdout_truncated,
            stderr_truncated=result.stderr_truncated,
            connection_generation=generation,
            replayed=replayed,
        )


__all__ = ["CommandResult", "OpenSshSupervisor", "classify_connection_failure"]
