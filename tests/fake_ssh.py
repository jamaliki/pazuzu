#!/usr/bin/env python3
"""Small OpenSSH stand-in used by Pazuzu's failure tests."""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import signal
import socket
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

STATE_FILE = Path(os.environ["PAZUZU_FAKE_SSH_STATE"])
LOCK_FILE = STATE_FILE.with_suffix(".lock")


def update_state(change: Callable[[dict[str, Any]], None]) -> dict[str, Any]:
    LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)
    with LOCK_FILE.open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        state = json.loads(STATE_FILE.read_text()) if STATE_FILE.exists() else {}
        change(state)
        temporary = STATE_FILE.with_suffix(f".{os.getpid()}.tmp")
        temporary.write_text(json.dumps(state))
        os.replace(temporary, STATE_FILE)
        return state


def read_state() -> dict[str, Any]:
    return update_state(lambda state: None)


def option(flag: str) -> str | None:
    try:
        return sys.argv[sys.argv.index(flag) + 1]
    except (ValueError, IndexError):
        return None


def ssh_option(name: str) -> str | None:
    arguments = sys.argv[1:]
    for index, value in enumerate(arguments[:-1]):
        if value == "-o" and arguments[index + 1].lower().startswith(name.lower() + "="):
            return arguments[index + 1].split("=", 1)[1]
    return None


def process_alive(pid: Any) -> bool:
    try:
        os.kill(int(pid), 0)
    except (OSError, TypeError, ValueError):
        return False
    return True


def run_control(control_path: Path, operation: str) -> int:
    state = read_state()
    pid = state.get("master_pid")
    if operation == "check":
        if pid is not None and state.get("stalled_check_pid") == pid:
            # A starved machine: the client takes this long just to ask.
            time.sleep(float(state.get("check_seconds", 1.0)))
        return 0 if ask_master(control_path, b"check") else 255
    if operation == "exit":
        pid = ask_master(control_path, b"exit")
        for _ in range(100):
            if not process_alive(pid):
                break
            time.sleep(0.01)
        return 0 if pid else 255
    return 255


def ask_master(control_path: Path, operation: bytes) -> int | None:
    """Reach whichever master listens on this path, as OpenSSH clients do."""

    with socket.socket(socket.AF_UNIX) as client:
        try:
            client.connect(str(control_path))
            client.sendall(operation)
            return int(client.recv(32))
        except (OSError, ValueError):
            return None


def run_master(control_path: Path) -> int:
    state = read_state()
    update_state(
        lambda current: current.update(master_attempts=int(current.get("master_attempts", 0)) + 1)
    )
    if int(state.get("stalled_starts", 0)) > 0:
        # A proxy that accepts the connection and never sends a banner.
        update_state(lambda s: s.update(stalled_starts=int(s["stalled_starts"]) - 1))
        time.sleep(60)
        return 255
    if state.get("auth_wait"):
        update_state(lambda current: current.update(auth_wait_pid=os.getpid()))
        print("Waiting on browser...", file=sys.stderr, flush=True)
        time.sleep(60)
        return 255
    if state.get("auth_required"):
        print("SSH provider authentication required; renew credentials", file=sys.stderr)
        return 255
    if state.get("offline"):
        print("connect to host: operation timed out", file=sys.stderr)
        return 255
    control_path.parent.mkdir(parents=True, exist_ok=True)
    control_path.unlink(missing_ok=True)
    listener = socket.socket(socket.AF_UNIX)
    listener.bind(str(control_path))
    listener.listen()
    listener.settimeout(0.02)
    stopped = False

    def stop(_signum: int, _frame: Any) -> None:
        nonlocal stopped
        stopped = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    def started(current: dict[str, Any]) -> None:
        current["master_pid"] = os.getpid()
        current["master_starts"] = int(current.get("master_starts", 0)) + 1
        current["healthy"] = True
        current.setdefault("events", []).append(["start", os.getpid()])

    update_state(started)
    while not stopped:
        try:
            connection, _ = listener.accept()
        except TimeoutError:
            continue
        with connection:
            connection.settimeout(0.5)
            with contextlib.suppress(OSError):
                stopped = connection.recv(16) == b"exit" or stopped
                connection.sendall(str(os.getpid()).encode())
    listener.close()
    control_path.unlink(missing_ok=True)
    def stopped(current: dict[str, Any]) -> None:
        if current.get("master_pid") == os.getpid():
            current["master_pid"] = None
        current.setdefault("events", []).append(["stop", os.getpid()])

    update_state(stopped)
    return 0


def run_session(command: str) -> int:
    state = read_state()
    if command == "true" and int(state.get("slow_probes", 0)) > 0:
        # A busy login host: the session opens, but only after a long delay.
        update_state(lambda current: current.update(slow_probes=int(current["slow_probes"]) - 1))
        time.sleep(float(state.get("slow_seconds", 1.0)))
    if command == "true" and int(state.get("failing_probes", 0)) > 0:
        # A probe that OpenSSH reports as failed while the master stays up.
        update_state(
            lambda current: current.update(failing_probes=int(current["failing_probes"]) - 1)
        )
        sys.stderr.write(str(state.get("probe_stderr", "")))
        return int(state.get("probe_exit", 255))
    update_state(
        lambda current: current.setdefault("events", []).append(
            ["session", command, bool(state.get("healthy", False))]
        )
    )
    if not state.get("healthy", False):
        print("mux_client_request_session: master session failed", file=sys.stderr)
        return 255
    if command != "true" and state.get("fail_next"):
        def fail(current: dict[str, Any]) -> None:
            current["fail_next"] = False
            current["healthy"] = False

        update_state(fail)
        print("broken pipe", file=sys.stderr)
        return 255
    if command == "exit-255":
        print("remote program chose 255", file=sys.stderr)
        return 255
    if command == "sleep":
        update_state(lambda current: current.update(session_pid=os.getpid()))
        time.sleep(60)
        return 0
    if command == "cat":
        sys.stdout.buffer.write(sys.stdin.buffer.read())
        return 0
    if command == "python3 -":
        sys.stdout.buffer.write(sys.stdin.buffer.read())
        return 0
    if command.startswith("mkdir -p -- ") and command.endswith(" && sbatch --parsable"):
        script = sys.stdin.buffer.read().decode()

        def submit(current: dict[str, Any]) -> None:
            current["last_sbatch_script"] = script
            current["slurm_job_id"] = str(current.get("slurm_job_id", "12345"))
            current["slurm_state"] = "RUNNING"

        submitted = update_state(submit)
        print(f"{submitted['slurm_job_id']};fake-cluster")
        return 0
    if command.startswith("rows=$(squeue -h -j "):
        if state.get("slurm_state") in {"PENDING", "RUNNING"}:
            print("squeue")
            print(f"{state['slurm_job_id']}|{state['slurm_state']}|00:01|02:00:00|gpu-1")
        else:
            print("sacct 0")
            if state.get("slurm_job_id"):
                print(f"{state['slurm_job_id']}|{state['slurm_state']}|00:05|0:0")
        return 0
    if command.startswith("scancel -- "):
        update_state(lambda current: current.update(slurm_state="CANCELLED"))
        return 0
    if command == "large-output":
        sys.stdout.write("x" * 1024)
        return 0
    if command == "large-gateway-output":
        sys.stdout.write("x" * (128 * 1024))
        return 0
    print(f"ran:{command}")
    return 0


def mux_hello() -> bool:
    """Wait for the master's hello, giving up at `ConnectTimeout` as OpenSSH does."""

    delay = float(read_state().get("hello_seconds", 0.0))
    deadline = ssh_option("ConnectTimeout")
    if deadline is not None and delay > float(deadline):
        time.sleep(float(deadline))
        print("muxclient: master hello exchange failed", file=sys.stderr)
        return False
    time.sleep(delay)
    return True


def read_user_config(role: str) -> None:
    """Model a user configuration whose `Match exec` makes every reader wait."""

    state = update_state(
        lambda current: current.setdefault("config_reads", []).append(role)
    )
    time.sleep(float(state.get("config_seconds", 0.0)))


def main() -> int:
    control = option("-S") or ssh_option("ControlPath")
    if not control:
        print("fake ssh requires a control path", file=sys.stderr)
        return 64
    control_path = Path(control)
    operation = option("-O")
    if option("-F") != "/dev/null":
        read_user_config(operation or ("master" if "-N" in sys.argv else "session"))
    if "-N" in sys.argv:
        return run_master(control_path)
    if not mux_hello():
        return 255
    if operation:
        return run_control(control_path, operation)
    return run_session(sys.argv[-1])


if __name__ == "__main__":
    raise SystemExit(main())
