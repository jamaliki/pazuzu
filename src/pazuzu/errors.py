"""Public Pazuzu error types."""

from __future__ import annotations


class PazuzuError(RuntimeError):
    """Base class for expected gateway failures.

    ``may_have_started`` says whether the remote command could have begun. It is
    False only when Pazuzu knows that it sent nothing, so a caller may submit
    the same work again without checking the cluster first.
    """

    may_have_started = True


class ConnectionUnavailable(PazuzuError):
    """The SSH master could not become usable."""

    may_have_started = False


class CommandTimedOut(PazuzuError):
    """A bounded remote command exceeded its deadline."""


class CommandNotStarted(CommandTimedOut):
    """The deadline passed before Pazuzu sent the command."""

    may_have_started = False


class UncertainExecution(PazuzuError):
    """Transport failed after a command may have begun remotely."""


class ProtocolError(PazuzuError):
    """A local gateway request or response was malformed."""


class GatewayUnavailable(ProtocolError):
    """No gateway accepted the request."""

    may_have_started = False


# The gateway reports its own errors by class name. Anything else, such as a
# rejected argument, arrives as a plain PazuzuError.
_BY_NAME = {
    item.__name__: item
    for item in (
        ConnectionUnavailable, CommandTimedOut, CommandNotStarted, UncertainExecution, ProtocolError,
    )
}


def from_gateway(name: object, message: str, may_have_started: object = None) -> PazuzuError:
    """Rebuild the error a gateway reported."""

    error = _BY_NAME.get(name if isinstance(name, str) else "", PazuzuError)(message)
    if isinstance(may_have_started, bool):
        error.may_have_started = may_have_started
    return error
