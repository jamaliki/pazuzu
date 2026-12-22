"""Keep a second authenticated master ready to replace a lost one."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import time
from collections.abc import Callable

from .errors import PazuzuError
from .lease import SessionBudget
from .transport import OpenSshTransport, SshSettings, _master_owner_file

CHECK_SECONDS = 5.0
PROBE_SECONDS = 5.0
RETRY_SECONDS = (15.0, 600.0)


class Standby:
    """Own at most one spare master, which carries no work until it is taken.

    The spare signs in separately, on its own control path. It never waits for
    a person: if the provider asks for one, the attempt ends and the next one
    comes ten minutes later. A gateway that crashed can leave a spare behind,
    so each new gateway stops those it finds.
    """

    def __init__(self, settings: SshSettings, wanted: Callable[[], bool]) -> None:
        self.settings = settings
        self._wanted = wanted
        self._spare: OpenSshTransport | None = None
        self._starting: OpenSshTransport | None = None
        self._task: asyncio.Task[None] | None = None

    @property
    def state(self) -> str:
        if not self.settings.standby:
            return "off"
        if self._spare is not None and not self._spare.master_exited():
            return "ready"
        return "preparing" if self._starting is not None else "missing"

    def start(self) -> None:
        if self.settings.standby and self._task is None:
            self._task = asyncio.create_task(self._keep(), name="pazuzu-standby")

    async def close(self) -> None:
        task, self._task = self._task, None
        if task is not None:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
        await self._drop()

    async def take(self) -> OpenSshTransport | None:
        """Give away the spare if it can still open a session."""

        spare, self._spare = self._spare, None
        if spare is None:
            return None
        try:
            if await self._usable(spare):
                return spare
        except BaseException:
            # Nobody else knows about it now, so a gateway that stops here must stop it.
            await spare.stop_master()
            raise
        await spare.stop_master()
        return None

    async def recheck(self) -> None:
        """Drop a spare that did not survive a sleep or a change of network."""

        spare = self._spare
        if spare is not None and not await self._usable(spare) and self._spare is spare:
            await self._drop()

    async def _usable(self, spare: OpenSshTransport) -> bool:
        return not spare.master_exited() and (await spare.probe(PROBE_SECONDS)).outcome == "ok"

    async def _drop(self) -> None:
        spare, self._spare = self._spare, None
        if spare is not None:
            await spare.stop_master()

    def _transport(self) -> OpenSshTransport:
        path = self.settings.control_path
        settings = dataclasses.replace(
            self.settings,
            control_path=path.with_name(f"{path.name}.s{time.time_ns() // 1_000_000 % 10**8}"),
            signin_timeout=0.0, standby=False, warm_sessions=0,
        )
        # Its sessions belong to another connection, so they have their own budget.
        budget = SessionBudget(path.with_name(f"{path.name}.standby"), self.settings.max_sessions)
        return OpenSshTransport(settings, budget)

    async def _sweep(self) -> None:
        path = self.settings.control_path
        for receipt in path.parent.glob(f"{path.name}.s[0-9]*.owner"):
            settings = dataclasses.replace(
                self.settings, control_path=receipt.with_suffix(""), standby=False
            )
            if _master_owner_file(settings.control_path) == receipt:
                await OpenSshTransport(settings).stop_master()

    async def _keep(self) -> None:
        await self._sweep()
        failures = 0
        while True:
            await asyncio.sleep(CHECK_SECONDS)
            if self._spare is not None and self._spare.master_exited():
                await self._drop()
            if self._spare is not None or not self._wanted():
                continue
            candidate = self._starting = self._transport()
            try:
                await candidate.start_master()
            except (OSError, PazuzuError) as exc:
                self._starting = None
                failures += 1
                shortest, longest = RETRY_SECONDS
                signing_in = "browser" in str(exc).lower() or "login" in str(exc).lower()
                await asyncio.sleep(
                    longest if signing_in else min(longest, shortest * 2 ** (failures - 1))
                )
            else:
                failures, self._spare = 0, candidate
            finally:
                self._starting = None


__all__ = ["Standby"]
