"""Run a bounded Codex session on one Slurm worker."""

from __future__ import annotations

import fcntl
import re
import shlex
import sys
from pathlib import Path

from . import launchd
from .attach import stream
from .client import PazuzuClient
from .errors import PazuzuError
from .gateway import default_socket_path
from .slurm import SlurmHandle, SlurmJob, SlurmResources, validate_job_id

NAME = "pazuzu-codex"
SERVER = """set -eu
umask 077
read -r kind key comment < /etc/ssh/ssh_host_ed25519_key.pub
printf 'worker-key %s %s %s %s\\n' "$SLURM_JOB_ID" "$SLURM_JOB_NODELIST" "$kind" "$key"
runtime=/tmp/pazuzu-$UID
mkdir -p -m 700 "$runtime"
[[ -O $runtime && ! -L $runtime && $(stat -c %a "$runtime") == 700 ]] || exit 1
sock="$runtime/worker-$SLURM_JOB_ID.sock"
trap 'test ! -S "$sock" || unlink "$sock"' EXIT
codex app-server --listen "unix://$sock"
"""


async def allocation(client: PazuzuClient) -> dict[str, str] | None:
    """Only accept a single job owned by the gateway user."""
    result = await client.read(
        f"""squeue -h -u "$USER" -n {NAME} -o '%i|%T|%N'""", timeout=30
    )
    if result.exit_code or result.stdout_truncated or result.stderr.strip():
        raise PazuzuError("Could not verify the Codex queue. Check the queue before retrying.")
    rows = result.stdout.splitlines()
    if not rows:
        return None
    if len(rows) != 1:
        raise PazuzuError("Multiple Codex jobs exist. Check the queue.")
    fields = rows[0].strip().split("|")
    if len(fields) != 3 or not fields[1]:
        raise PazuzuError("Could not parse the Codex queue.")
    job_id, state, node = fields
    worker = ""
    if state == "RUNNING":
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.-]{0,252}", node):
            raise PazuzuError("Expected one worker name from Slurm.")
        worker = node
    return {"job_id": validate_job_id(job_id), "state": state, "worker": worker}


async def start_session(client: PazuzuClient, partition: str, limit: str) -> SlurmHandle:
    if not (await client.health()).get("session_healthy"):
        raise PazuzuError("The gateway could not open a healthy session.")
    current = await allocation(client)
    if current:
        raise PazuzuError(f"Codex job {current['job_id']} already exists.")
    return await _submit(client, partition, limit)


async def _submit(client: PazuzuClient, partition: str, limit: str, memory_gb: int = 2) -> SlurmHandle:
    home = await client.read('printf "%s" "$HOME"', timeout=30)
    if home.exit_code or home.stdout_truncated or not re.fullmatch(r"/[\w./-]+", home.stdout):
        raise PazuzuError("Could not resolve the remote home directory.")
    root = home.stdout + "/.local/state/pazuzu/codex"
    job = SlurmJob(
        name=NAME,
        cwd=root,
        log_dir=root,
        argv=("/bin/bash", "-lc", SERVER),
        resources=SlurmResources(memory_gb_per_node=memory_gb, time_limit=limit, partition=partition),
    )
    return await client.submit_slurm(job)


async def up(
    client: PazuzuClient, hours: int, partition: str, python: str | None, *, memory_gb: int = 2
) -> dict:
    """Bind the local relay to one job without renewing an existing allocation."""
    if sys.platform != "darwin" or client.socket_path != default_socket_path().resolve():
        raise PazuzuError("The Mac relay requires the default Pazuzu gateway.")
    if hours < 1:
        raise ValueError("Provide a positive number of hours.")
    if memory_gb < 1:
        raise ValueError("Provide a positive number of GiB.")
    python = python or launchd.codex_python()
    if not python or not Path(python).is_absolute():
        raise PazuzuError("Provide --python with the absolute remote uv Python path.")
    with client.socket_path.with_name("codex-up.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise PazuzuError("Another codex up is in progress. Check codex status.") from exc
        if not (await client.health()).get("session_healthy"):
            raise PazuzuError("The gateway could not open a healthy session.")
        current = await allocation(client)
        if current and current["state"] not in {"RUNNING", "PENDING"}:
            raise PazuzuError("Check the existing job with pazuzu codex status.")
        check = await client.read(
            f'test -x {shlex.quote(python)} && test -r "$HOME/.local/bin/pazuzu-codex-relay.py"'
            ' && test -x "$HOME/.local/bin/codex" && command -v socat && command -v srun',
            timeout=30,
        )
        if check.exit_code or check.stdout_truncated:
            raise PazuzuError("Check remote Python, the Codex launcher, relay, socat and srun.")
        if current:
            job_id = current["job_id"]
        else:
            handle = await _submit(client, partition, f"{hours:02d}:00:00", memory_gb)
            job_id = handle.job_id
        try:
            agent = launchd.install_codex(job_id, python)
        except (RuntimeError, OSError, ValueError) as exc:
            raise PazuzuError(
                f"Job {job_id} exists. Repair the relay with "
                f"pazuzu codex manage {job_id} {shlex.quote(python)}: {exc}"
            ) from exc
        return {"job_id": job_id, "state": current["state"] if current else "SUBMITTED",
                "reused": bool(current), "agent": str(agent)}


async def active_worker(client: PazuzuClient) -> tuple[str, str]:
    current = await allocation(client)
    if not current or current["state"] != "RUNNING":
        raise PazuzuError("No Codex worker is running.")
    return current["job_id"], current["worker"]


async def worker_key(client: PazuzuClient) -> str:
    """Read the worker's public host key via the authenticated Slurm log."""
    job_id, worker = await active_worker(client)
    log = f'$HOME/.local/state/pazuzu/codex/{NAME}-{job_id}.out'
    result = await client.read(f'head -n 1 -- "{log}"', timeout=30)
    fields = result.stdout.split()
    if (
        result.exit_code or result.stdout_truncated or len(fields) != 5
        or fields[:4] != ["worker-key", job_id, worker, "ssh-ed25519"]
        or not re.fullmatch(r"AAAAC3NzaC1lZDI1NTE5AAAAI[A-Za-z0-9+/]{43}", fields[4])
    ):
        raise PazuzuError("No valid host key for this allocation.")
    return f"pazuzu-codex ssh-ed25519 {fields[4]}"


async def proxy_worker(client: PazuzuClient, job_id: str | None, worker: str | None) -> int:
    """Recheck placement before each connection. Never replay SSH traffic."""
    actual = await active_worker(client)
    if (job_id, worker) != (None, None) and actual != (job_id, worker):
        raise PazuzuError("The requested Codex job is not running on this worker.")
    _, worker = actual
    return await stream(client.socket_path, worker=worker)
