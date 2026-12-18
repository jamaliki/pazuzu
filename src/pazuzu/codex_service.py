"""Supervise one private Codex relay for the lifetime of a Slurm job."""

import asyncio
import contextlib
import shlex
import signal
import sys
import time

from .attach import step_command
from .client import PazuzuClient
from .codex import allocation
from .errors import PazuzuError
from .gateway import call_gateway, default_state_dir
from .lease import SessionBudget
from .process import stop_process
from .slurm import validate_job_id
from .transport import CLIENT_CONFIG, DEFAULT_MAX_SESSIONS, SshAttachment


def relay_command(job_id, node, uid, python, helper):
    remote = f"/tmp/pazuzu-{uid}"
    task = step_command(job_id, node, [
        python, "-I", "-u", helper, "worker", f"{remote}/worker-{job_id}.sock",
    ], relay=True)
    return shlex.join([python, "-I", "-u", helper, "login"]) + " " + task


def ssh_args(master):
    return [
        master.ssh_binary, *CLIENT_CONFIG, "-S", str(master.control_path),
        "-o", "ControlMaster=no", "-o", "ControlPersist=no", "-o", "ProxyCommand=/usr/bin/false",
    ]


async def forward(master, operation, spec):
    proc = await asyncio.create_subprocess_exec(
        *ssh_args(master), "-O", operation, "-L", spec, master.host, start_new_session=True,
    )
    try:
        if await asyncio.wait_for(proc.wait(), 10) and operation == "forward":
            raise PazuzuError("Could not forward the private Codex socket.")
    finally:
        await stop_process(proc)


async def connected(client, master, command, uid):
    endpoint = default_state_dir() / "codex.sock"
    spec = f"{endpoint}:/tmp/pazuzu-{uid}/codex.sock"
    proc = await asyncio.create_subprocess_exec(
        *ssh_args(master), "-T", master.host, command,
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, start_new_session=True,
    )
    try:
        if await asyncio.wait_for(proc.stdout.readline(), 90) != b"ready\n":
            raise PazuzuError("The remote relay did not confirm startup.")
        if endpoint.is_socket():
            endpoint.unlink()
        await forward(master, "forward", spec)
        print(f"Ready on {endpoint} through generation {master.generation}", flush=True)
        while proc.returncode is None:
            try:
                await asyncio.wait_for(proc.wait(), 10)
            except TimeoutError:
                status = await client.health(probe=False, timeout=5)
                if status["generation"] != master.generation:
                    break
    finally:
        proc.stdin.close()
        await stop_process(proc)
        with contextlib.suppress(OSError, TimeoutError):
            await forward(master, "cancel", spec)
        if endpoint.is_socket():
            endpoint.unlink()


async def attempt(client, job_id, python):
    job = await allocation(client)
    if not job or job["job_id"] != job_id:
        return False
    if job["state"] != "RUNNING":
        raise PazuzuError("Waiting for the CPU worker.")
    info = await client.read('id -u && printf "%s" "$HOME"', timeout=30)
    uid, _, home = info.stdout.partition("\n")
    if info.exit_code or not uid.isdecimal() or not home.startswith("/") or info.stdout_truncated:
        raise PazuzuError("Could not verify the login account.")
    command = relay_command(job_id, job["worker"], uid, python, home + "/.local/bin/pazuzu-codex-relay.py")
    master = SshAttachment.from_dict(
        await call_gateway(client.socket_path, "connection_attachment", timeout=140)
    )
    budget = SessionBudget.published(master.control_path, DEFAULT_MAX_SESSIONS)
    with await budget.bridges().acquire_async(timeout=10):
        await connected(client, master, command, uid)
    return True


async def supervise(client: PazuzuClient, job_id, python):
    validate_job_id(job_id)
    loop = asyncio.get_running_loop()
    task = asyncio.current_task()
    loop.add_signal_handler(signal.SIGTERM, task.cancel)
    delay = 1
    try:
        while True:
            start = time.monotonic()
            try:
                if not await attempt(client, job_id, python):
                    return 0
            except (PazuzuError, OSError, TimeoutError) as exc:
                print(f"Codex relay: {exc}", file=sys.stderr, flush=True)
            if time.monotonic() - start > 60:
                delay = 1
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30)
    except asyncio.CancelledError:
        return 0
    finally:
        loop.remove_signal_handler(signal.SIGTERM)
