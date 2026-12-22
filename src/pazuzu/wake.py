"""Notice that this machine slept or changed network."""

from __future__ import annotations

import socket
import time

SLEEP_SECONDS = 5.0


def local_address() -> str | None:
    """The address this machine would use for outside traffic, or None when offline.

    Connecting a UDP socket only selects a route. It sends no packet, and
    192.0.2.1 is reserved for documentation, so nothing is ever contacted.
    """

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
        try:
            probe.connect(("192.0.2.1", 9))
            return probe.getsockname()[0]
        except OSError:
            return None


class SleepClock:
    """Report time spent asleep since the last call.

    The monotonic clock stops while macOS or Linux sleeps and the wall clock
    does not, so the difference between them is the time asleep. A deadline on
    the monotonic clock therefore survives a night's sleep unchanged.
    """

    def __init__(self) -> None:
        self._wall, self._monotonic = time.time(), time.monotonic()

    def slept(self) -> float:
        wall, monotonic = time.time(), time.monotonic()
        asleep = (wall - self._wall) - (monotonic - self._monotonic)
        self._wall, self._monotonic = wall, monotonic
        return asleep if asleep > SLEEP_SECONDS else 0.0


class NetworkWatch:
    """Say why an open connection may have died, without contacting anything."""

    def __init__(self) -> None:
        self._clock = SleepClock()
        self._address = local_address()

    def change(self) -> str | None:
        """The change since the last call, or None. Going offline is not one."""

        slept, address = self._clock.slept(), local_address()
        moved = address is not None and address != self._address
        self._address = address
        if slept:
            return f"machine slept for {slept:.0f}s"
        return "network address changed" if moved else None
