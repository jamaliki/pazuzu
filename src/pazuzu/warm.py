"""Prepare independent SSH sessions for a single command each."""

from __future__ import annotations

import asyncio
import contextlib
import math
import time
from dataclasses import dataclass

from .errors import CommandTimedOut, UncertainExecution
from .lease import SessionLease
from .process import ProcessResult, finish_process, stop_process
from .transport import OpenSshTransport

# Bash reads through the first NUL only. The new shell inherits the remaining
# bytes as stdin. EOF before the delimiter must never execute a partial command.
READY = b"pazuzu-ready-v1\n"
ACCEPTED = b"pazuzu-accepted-v1\n"
PREPARE = (
    'test -n "${BASH_VERSION:-}" || exit 125; '
    "printf 'pazuzu-ready-v1\\n'; "
    "IFS= read -r -d '' pazuzu_command || exit 125; "
    "printf 'pazuzu-accepted-v1\\n'; "
    'exec "$BASH" -c -- "$pazuzu_command"'
)
IDLE_SECONDS = 120
# Pazuzu reports its own deadline first; the remote end follows this much later.
STOP_GRACE_SECONDS = 5


def stop_after(command: str, timeout: float) -> str:
    """Have the remote shell end ``command`` once its caller has given up on it.

    Closing an SSH channel does not stop the command behind it. The watchdog
    waits for the command's shell to exit and signals the process group only
    when ``timeout`` reports 124, so a host without these GNU tools runs the
    command unwatched. It is detached twice: a bare ``wait`` in the command
    does not see it, and it holds none of the channel's pipes. ``sshd`` starts
    each command as the leader of its own process group, so ``$$`` names it. The
    final signal names the leader first, before it can start another child.
    """

    limit = math.ceil(timeout) + STOP_GRACE_SECONDS
    return (
        f"( ( timeout {limit} tail --pid=$$ -f /dev/null; [ $? = 124 ] || exit; trap '' TERM; "
        "kill -TERM -- -$$; sleep 2; kill -KILL -- $$ -$$ ) </dev/null >/dev/null 2>&1 & )\n"
        f"{command}"
    )


@dataclass
class Channel:
    process: asyncio.subprocess.Process
    lease: SessionLease

    async def run(self, command: str, stdin: bytes, timeout: float, limit: int) -> ProcessResult:
        """Send the command once. Never retry a missing acknowledgement."""

        try:
            result = await finish_process(
                self.process, stdin=command.encode() + b"\0" + stdin,
                timeout=timeout, output_limit=limit + len(ACCEPTED),
            )
        except TimeoutError as exc:
            raise CommandTimedOut(f"remote command exceeded its {timeout:g}s deadline") from exc
        finally:
            self.lease.release()
        if not result.stdout.startswith(ACCEPTED):
            raise UncertainExecution("SSH did not confirm receipt. Pazuzu did not replay the command.")
        return ProcessResult(
            result.exit_code, result.stdout[len(ACCEPTED):], result.stderr[:limit],
            result.stdout_truncated, result.stderr_truncated or len(result.stderr) > limit,
        )


class WarmPool:
    """Hold operation leases from preparation through completion or expiry."""

    def __init__(self, transport: OpenSshTransport) -> None:
        self.transport = transport
        self.slots = transport.budget.operations()
        self.tasks: dict[asyncio.Event, asyncio.Task[None]] = {}
        self.ready: dict[asyncio.Event, Channel] = {}
        self.retry_after = 0.0
        self.hits = 0
        self.failures = 0
        self.bash = False  # a channel has shown that the host runs commands with Bash

    def fill(self) -> None:
        """Prepare spares on demand. A quiet gateway stops opening new sessions."""

        if time.monotonic() < self.retry_after:
            return
        # A command can release its lease before the event loop runs the
        # completion callback of a preparation that found no spare capacity.
        for key, task in list(self.tasks.items()):
            if task.done():
                del self.tasks[key]
        while len(self.tasks) < self.transport.settings.warm_sessions:
            claimed = asyncio.Event()
            task = asyncio.create_task(self._prepare(claimed))
            self.tasks[claimed] = task
            task.add_done_callback(lambda _, key=claimed: self.tasks.pop(key, None))

    def take(self) -> Channel | None:
        for claimed, channel in self.ready.items():
            if channel.process.returncode is None:
                claimed.set()
                del self.ready[claimed]
                del self.tasks[claimed]
                self.hits += 1
                return channel
        return None

    def yield_capacity(self) -> None:
        """Give foreground requests priority over spare sessions."""

        self.ready.clear()
        for task in self.tasks.values():
            if not task.cancelling():
                task.cancel()

    async def clear(self) -> None:
        """Discard unused channels before replacing or detaching the master."""

        tasks = list(self.tasks.values())
        self.yield_capacity()
        await asyncio.gather(*tasks, return_exceptions=True)
        self.tasks.clear()
        self.ready.clear()
        self.retry_after = 0.0

    def _reserve(self) -> SessionLease | None:
        # Leave an operation slot free even when bridges already hold leases.
        try:
            with self.slots.acquire(timeout=0):
                return self.slots.acquire(timeout=0)
        except TimeoutError:
            return None

    async def _open(self) -> asyncio.subprocess.Process:
        # Keep the process handle even if a foreground request needs its slot
        # while asyncio is still setting up the pipes.
        spawn = asyncio.create_task(asyncio.create_subprocess_exec(
            *self.transport.session_argv(PREPARE),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE, start_new_session=True,
        ))
        try:
            return await asyncio.shield(spawn)
        except asyncio.CancelledError:
            await stop_process(await spawn)
            raise

    async def _prepare(self, claimed: asyncio.Event) -> None:
        process = None
        lease = None
        try:
            lease = self._reserve()
            if lease is None:
                return
            process = await self._open()
            assert process.stdout is not None
            async with asyncio.timeout(self.transport.settings.probe_timeout):
                if await process.stdout.readexactly(len(READY)) != READY:
                    raise ValueError("The remote shell did not send the expected greeting.")
            self.bash = True
            self.ready[claimed] = Channel(process, lease)
            deadline = time.monotonic() + IDLE_SECONDS
            while not claimed.is_set() and process.returncode is None:
                if time.monotonic() >= deadline:
                    break
                with contextlib.suppress(TimeoutError):
                    async with asyncio.timeout(1):
                        await claimed.wait()
        except (OSError, EOFError, ValueError):
            self.failures += 1
            self.retry_after = time.monotonic() + 60
        finally:
            self.ready.pop(claimed, None)
            if not claimed.is_set() and lease is not None:
                try:
                    if process is not None:
                        await stop_process(process)
                finally:
                    lease.release()
