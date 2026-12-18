"""Install a reversible login-shell launcher for Slurm-backed Codex sessions."""

import re
import shlex
from pathlib import Path

from . import relay
from .attach import STEP_OPTIONS
from .client import PazuzuClient
from .codex import NAME
from .errors import PazuzuError


def launcher() -> str:
    return rf'''#!/bin/bash
# Pazuzu Codex launcher v2
set -eu
binary="$HOME/.local/bin/codex.pazuzu-original"
if [[ -n "${{SLURM_JOB_ID:-}}" || " $* " != *" app-server "* ]]; then
    exec "$binary" "$@"
fi
if [[ " $* " == *" app-server proxy "* ]]; then
    root=/tmp/pazuzu-$UID
    [[ -O $root && ! -L $root && $(stat -c %a "$root") == 700 ]] || exit 1
    exec socat STDIO UNIX-CONNECT:"$root/codex.sock"
fi
row=$(squeue -h -u "$USER" -n {NAME} -o '%i|%T|%N')
if [[ ! $row =~ ^([0-9]+)\|RUNNING\|([A-Za-z0-9][A-Za-z0-9.-]*)$ ]]; then
    echo "Codex requires one running {NAME} job." >&2
    exit 1
fi
job=${{BASH_REMATCH[1]}}
node=${{BASH_REMATCH[2]}}
options=({shlex.join(STEP_OPTIONS)} --overlap)
exec srun --jobid="$job" --nodelist="$node" "${{options[@]}}" "$binary" "$@"
'''


async def configure_launcher(
    client: PazuzuClient, target: str, *, remove: bool, previous: str | None = None,
) -> None:
    """Change only a verified symlink or an unchanged launcher we installed."""
    if previous and (remove or not re.fullmatch("[0-9a-f]{64}", previous)):
        raise ValueError("An upgrade requires the SHA-256 of the previous launcher.")
    script = '''set -eu
umask 077
cd "$HOME/.local/bin"
mkdir .codex-launcher.lock
trap 'rmdir .codex-launcher.lock' EXIT
backup=codex.pazuzu-original
tmp=$(mktemp .codex.XXXXXXXX)
trap 'rm -f -- "$tmp"; rmdir .codex-launcher.lock' EXIT
cat > "$tmp" <<'END_LAUNCHER'
''' + launcher() + '''END_LAUNCHER
bash -n "$tmp"
if [[ $2 == remove ]]; then
    [[ -L $backup && $(readlink "$backup") == "$1" && ! -L codex ]] || exit 1
    cmp -s "$tmp" codex
    mv -f "$backup" codex
    exit 0
fi
if [[ -n $3 ]]; then
    [[ -L $backup && $(readlink "$backup") == "$1" && ! -L codex ]] || exit 1
    if command -v sha256sum >/dev/null; then
        checksum=$(sha256sum codex)
    else
        checksum=$(shasum -a 256 codex)
    fi
    [[ ${checksum%% *} == "$3" ]] || exit 1
else
    [[ -L codex && $(readlink codex) == "$1" && -x "$1" ]] || exit 1
    [[ ! -e $backup && ! -L $backup ]] || exit 1
fi
cat > "$tmp.relay" <<'END_RELAY'
''' + Path(relay.__file__).read_text() + '''END_RELAY
chmod 700 "$tmp"
mv -f "$tmp.relay" pazuzu-codex-relay.py
if [[ -z $3 ]]; then
    ln -s "$1" "$backup"
fi
mv -f "$tmp" codex
'''
    mode = "remove" if remove else "install"
    command = shlex.join(["bash", "-s", "--", target, mode, previous or ""])
    result = await client.run(command, stdin=script, timeout=30)
    if result.exit_code:
        raise PazuzuError("Check the remote Codex launcher and backup before retrying.")
