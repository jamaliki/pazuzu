"""Stream a single job step through the gateway's SSH master."""

from __future__ import annotations

import asyncio
import re
import shlex
from collections.abc import Sequence
from pathlib import Path

from .errors import PazuzuError
from .gateway import call_gateway
from .lease import SessionBudget
from .slurm import validate_job_id
from .transport import CLIENT_CONFIG, DEFAULT_MAX_SESSIONS, SshAttachment

STEP_OPTIONS = ("--nodes=1", "--ntasks=1", "--cpus-per-task=1", "--exact", "--immediate=10")


def step_command(job_id: str, worker: str, argv: Sequence[str], *, relay: bool = False) -> str:
    """Pin the command to one existing allocation. Never allocate on failure."""
    validate_job_id(job_id)
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.-]{0,252}", worker):
        raise PazuzuError("Expected a single Slurm worker.")
    if isinstance(argv, (str, bytes)) or not argv or not argv[0] or argv[0].startswith("-"):
        raise ValueError("Provide an executable and its arguments.")
    options = ("--overlap", "--unbuffered") if relay else ()
    return shlex.join([
        "srun", f"--jobid={job_id}", f"--nodelist={worker}", *STEP_OPTIONS, *options, *argv,
    ])


async def stream(socket: Path, *, command: str | None = None, worker: str | None = None) -> int:
    """Give one child the standard streams. Never retry a lost connection."""
    if (command is None) == (worker is None):
        raise ValueError("Choose a command or a worker connection.")
    info = await call_gateway(socket, "connection_attachment", timeout=30)
    master = SshAttachment.from_dict(info)
    budget = SessionBudget.published(master.control_path, DEFAULT_MAX_SESSIONS)
    channel = ["-T", master.host, command] if command is not None else [
        "-W", f"{worker}:22", master.host,
    ]
    with await budget.bridges().acquire_async(timeout=5):
        proc = await asyncio.create_subprocess_exec(
            master.ssh_binary, *CLIENT_CONFIG, "-S", str(master.control_path),
            "-o", "ControlMaster=no", "-o", "ControlPersist=no",
            "-o", "ProxyCommand=/usr/bin/false", *channel,
        )
        try:
            return await proc.wait()
        finally:
            if proc.returncode is None:
                proc.terminate()
                await proc.wait()
