# Pazuzu

Pazuzu is a small local connection supervisor for OpenSSH. One long-running
gateway owns a foreground `ControlMaster`; command-line clients, dashboards,
and MCP servers use independent channels through that gateway.

Pazuzu does not handle SSH keys or passwords. It deliberately delegates hosts,
users, proxies, certificates, and authentication to the user's existing
OpenSSH configuration.

## Architecture at a Glance

### One Connection, Independent Channels

```mermaid
flowchart TB
    clients["Replaceable clients
CLI · Python · MCP adapter · dashboards"]
    socket[["Private Unix socket
bounded JSON requests"]]
    gateway["Local gateway
request routing · cancellation · status"]
    supervisor["OpenSSH supervisor
session limit · health · one repair lock"]
    maintainer["Background maintainer
real session probes · bounded backoff"]
    master["Private ControlMaster
one authenticated connection generation"]
    attachments["Direct byte channels
file transfers · tmux shells · service bridges"]
    remote["Configured remote host
independent SSH channels"]
    result[("Bounded command result
stdout · stderr · exit code · replay status")]

    clients --> socket --> gateway --> supervisor --> master --> remote --> result
    maintainer --> supervisor
    attachments --> master

    classDef client fill:#F4F0FF,stroke:#6D5BD0,color:#241C3A,stroke-width:1.5px;
    classDef socketNode fill:#F4EDC9,stroke:#9C7B21,color:#352B10,stroke-width:1.5px;
    classDef core fill:#5B4B8A,stroke:#C7B9FF,color:#FFFFFF,stroke-width:1.5px;
    classDef supervisorNode fill:#DDF7F3,stroke:#168B83,color:#123B38,stroke-width:1.5px;
    classDef transport fill:#E8F0FF,stroke:#4977B8,color:#172D4D,stroke-width:1.5px;
    classDef attachment fill:#FCE8DE,stroke:#D9674B,color:#44231A,stroke-width:1.5px;
    classDef resultNode fill:#FFF4E8,stroke:#D97745,color:#3A2117,stroke-width:1.5px;

    class clients client;
    class socket socketNode;
    class gateway core;
    class supervisor,maintainer supervisorNode;
    class master,remote transport;
    class attachments attachment;
    class result resultNode;
    linkStyle default stroke:#88859A,stroke-width:1.5px;
```

The gateway is the stable local coordination point, but it does not proxy bytes
through a second network stack. It opens independent OpenSSH channels through
one private master. The MCP adapter and ordinary clients own no SSH state and
can restart freely; a restarted gateway adopts a surviving master only after a
real remote session probe. Shells and bridges use separate channels on that same
master and reconnect without inventing another connection owner.

Only the master reads your SSH configuration, because that is where
authentication lives. The gateway's own clients of the master (control checks,
probes, commands, transfers, and bridges) run with `-F /dev/null` and are fully
specified by Pazuzu; only `pazuzu shell`, which runs in your terminal, keeps
your interactive settings. Reading the user's file would also run its
`Match exec` commands on every check: ScaleFT's documented block, for example,
makes each client wait on an `sft resolve` HTTPS request first, so even a local
check would wait on the network. Those clients also set no `ConnectTimeout`:
OpenSSH applies it to a client's hello with the master, so a master too busy to
answer in time would look like a failed one. Pazuzu's own deadlines bound them.

### One Command and Its Recovery Policy

```mermaid
flowchart TB
    request["Execute request
command · stdin · timeout · retry_safe"]
    ensure["Ensure connected
adopt healthy master or create one"]
    session["Open independent command channel
direct SSH fallback disabled"]
    exit255{"Exit code 255?"}
    success["Return CommandResult
bounded output · current generation"]
    probe["Probe the same master
open a real remote session"]
    alive{"Probe succeeds?"}
    remote255["Return 255 as remote result
the connection is still usable"]
    repair["Replace master under one lock
advance connection generation"]
    restored{"Connection restored?"}
    unavailable["Raise UncertainExecution
state is offline or authentication_required"]
    replay{"Request explicitly retry-safe?"}
    uncertain["Raise UncertainExecution
never duplicate an unsafe command"]
    once["Replay once on new generation
return replayed=true or fail"]

    request --> ensure --> session --> exit255
    exit255 -->|no| success
    exit255 -->|yes| probe --> alive
    alive -->|yes| remote255
    alive -->|no| repair --> restored
    restored -->|no| unavailable
    restored -->|yes| replay
    replay -->|no| uncertain
    replay -->|yes| once

    classDef requestNode fill:#F4F0FF,stroke:#6D5BD0,color:#241C3A,stroke-width:1.5px;
    classDef core fill:#5B4B8A,stroke:#C7B9FF,color:#FFFFFF,stroke-width:1.5px;
    classDef transport fill:#E8F0FF,stroke:#4977B8,color:#172D4D,stroke-width:1.5px;
    classDef choice fill:#FFF4E8,stroke:#D97745,color:#3A2117,stroke-width:1.5px;
    classDef safe fill:#DDF7F3,stroke:#168B83,color:#123B38,stroke-width:1.5px;
    classDef repairNode fill:#F4EDC9,stroke:#9C7B21,color:#352B10,stroke-width:1.5px;
    classDef danger fill:#FCE8DE,stroke:#D9674B,color:#44231A,stroke-width:1.5px;

    class request requestNode;
    class ensure core;
    class session,probe transport;
    class exit255,alive,restored,replay choice;
    class success,remote255,once safe;
    class repair repairNode;
    class unavailable,uncertain danger;
    linkStyle default stroke:#88859A,stroke-width:1.5px;
```

Exit code 255 is evidence, not a verdict. Pazuzu first checks whether the same
master can still open a real session. It replaces the connection when that
probe fails or the master stops answering, and replays only when the caller
declared the operation safe. A probe that is merely slow, or that the server
refuses for lack of sessions, while the master still answers points at a busy
remote host rather than a broken connection, so it is counted instead: the
connection is replaced only after three consecutive such probes, and never for
slow probes while a transfer is running. A local control check that runs out of
time is not an answer either way: while the master's process still runs, it is
kept.
Authentication failures leave the local gateway available but pause automatic
attempts until the user reauthorizes and requests `pazuzu reconnect`.

## Why

`ssh -O check` proves only that a master process answers on its control socket.
It does not prove that the connection can open a new remote session. Pazuzu
uses a bounded real command channel for health checks, disables direct fallback
during those checks, and replaces an unusable connection under one repair lock.

The execution contract is conservative:

- ordinary commands are never replayed after an uncertain disconnect;
- explicitly idempotent operations may be replayed once after a proven repair;
- remote exit code 255 is not assumed to be a transport failure when a fresh
  channel through the same master still succeeds.

## Install

```bash
uv tool install '.[mcp]'
```

The base package has no runtime dependencies. The `mcp` extra adds the stable
1.x Python MCP SDK.

## Gateway

Start one foreground gateway for a configured SSH host:

```bash
pazuzu serve --host example-host
```

On macOS, install an auto-restarting gateway and MCP adapter after validating
the foreground process:

```bash
pazuzu service install --host example-host --with-mcp
pazuzu service status
```

The LaunchAgents keep the local endpoints alive across process crashes and
laptop login sessions. A restarted gateway adopts its still-healthy private
ControlMaster instead of reconnecting. Remove both services with
`pazuzu service uninstall`; `pazuzu stop` alone is intentionally restarted by
launchd while the service remains installed.

The gateway and MCP adapter run as standard, not background, LaunchAgents. macOS
marks every socket a background job opens as background traffic and gives it
LEDBAT, a scavenger congestion controller that throttles the shared SSH
connection to a fraction of a long-distance link. An adopted master keeps the
policy of the gateway that started it, so after upgrading from a release that
installed background agents, run `pazuzu service install` again and then
`pazuzu reconnect --force` once. A background job's subprocesses also lose the
CPU to any other work: while other jobs kept a Mac busy, a background
`ssh -V` took two minutes to print its version, so probes timed out and a new
master could not finish connecting. Check with
`plutil -p ~/Library/LaunchAgents/*pazuzu.gateway.plist` after anything else
edits the agent.

The default local socket and private ControlMaster live below
`~/Library/Caches/pazuzu/` on macOS and `~/.cache/pazuzu/` elsewhere. Override
them with `--socket` and `--control-path` when running multiple gateways.

Use it from another shell:

```bash
pazuzu status --probe
pazuzu exec -- hostname
pazuzu exec -- 'squeue -u "$USER"'
python3 inspect.py | pazuzu exec -- python3 -
```

### File transfer

Copy and synchronize files through the gateway-owned ControlMaster. Each
transfer runs on its own channel within the gateway's session budget, alongside
commands and other transfers, and has a bounded local deadline:

```bash
# Upload and download one file. Use normal scp flags after `--`.
pazuzu cp -- local.txt :/remote/path/local.txt
pazuzu cp -- :/remote/path/result.json local-result.json
pazuzu cp -- -r local-directory :/remote/path/

# Use normal rsync arguments after `--`.
pazuzu rsync -- -av --partial local-directory/ :/remote/path/directory/
pazuzu rsync -- -av :/remote/path/results/ local-results/
```

Exactly one operand must use Pazuzu's `:path` form. Explicit `host:path`,
`rsync://`, SSH configuration overrides, and rsync remote-shell overrides are
rejected so a transfer cannot silently open another connection or target a
different host. Prefix a local filename containing a colon with `./` so it is
unambiguously local.

The gateway owns the native `scp` or `rsync` process, bounds its output, and
terminates the whole process group on cancellation or timeout (600 seconds by
default; override with `--timeout`; time spent waiting for a free session
counts). It never replays a transfer after a
disconnect because the destination may have been partially changed. Native
exit codes are preserved; use rsync's `--partial` or other application-level
recovery options when resumability is required.

Every transfer shares one encrypted TCP connection with everything else, so
parallel transfers raise throughput only until that connection is saturated.
Several large files usually move faster as a few concurrent `pazuzu rsync`
invocations than one after another.

### Short commands on slow connections

On hosts that use Bash for SSH commands, set `--warm-sessions 2` on
`pazuzu serve` or `pazuzu service install` to prepare two single-use channels.
The default is zero. A prepared channel holds an ordinary session lease.
Pazuzu leaves space for a command and the health probe when it prepares
spares. It gives up spare capacity when foreground work needs a slot.
Unused channels expire after two minutes. The next command starts refilling
the pool. Check `warm_ready`, `warm_hits` and `warm_failures` in `pazuzu status`.

Each spare runs a fixed Bash command that reads one NUL-terminated command
from stdin and replaces itself with a fresh Bash process. The rest of stdin
goes to that process. SSH logs see the fixed command, so keep this option
off where policy requires the command text in the SSH exec request. Startup
files may run twice. If no spare is ready, Pazuzu opens a normal channel
immediately. If the remote shell fails to confirm receipt, Pazuzu checks the
connection. It then replays a `client.read` once on an ordinary channel and
reports uncertain execution for anything else.

Errors carry `may_have_started`. It is false for `ConnectionUnavailable`,
`CommandNotStarted` and `GatewayUnavailable`, which mean that Pazuzu sent
nothing, so the caller may submit the same work again. After any other error,
check the remote state first.

Use one client for repeated calls. Ordinary commands need no separate health
probe. Use `health(probe=False)` for local state and `health(probe=True)` for
diagnostics or required site checks. Each explicit probe opens a real session.

```python
from pazuzu import PazuzuClient

async def inspect_host():
    client = PazuzuClient()
    first = await client.run("hostname")
    details = await client.batch(["pwd", "uname -s"])
    return first, details
```

For related reads, `pazuzu batch 'hostname' 'pwd' 'uname -s'` and the MCP
`execute_batch` tool take up to 32 commands on one channel. Each runs in its
own shell. They share a deadline and bounded stdout and stderr. The first
nonzero exit stops the batch. Pazuzu never replays it. Job status checks
use one channel for the queue lookup and any accounting lookup it needs.

### Interactive shell

Attach a real terminal to a persistent remote `tmux` session through the same
gateway-owned SSH connection:

```bash
pazuzu shell
pazuzu shell --session analysis
```

The remote host must have `tmux` installed. The default session is `pazuzu`;
named sessions let you keep independent shells. Run `exit` to end the remote
shell, or press `Ctrl-b d` to detach while leaving it available for a later
`pazuzu shell` invocation.

If SSH disconnects, Pazuzu leaves the remote `tmux` session and its foreground
command alone, repairs the gateway connection, and reattaches. Terminal input
is never buffered or replayed. If the gateway reports that SSH authorization is
required, complete the configured provider login in another terminal and run
`pazuzu reconnect`; the waiting shell reattaches automatically. Press `Ctrl-C`
while it is waiting to stop locally. Keep interactive work light on shared login
hosts and submit computation through the site's scheduler.

Pazuzu keeps its socket available when the network or authentication is down.
OpenSSH probes the encrypted connection every 15 seconds. Pazuzu opens a real
session once a minute. Between probes it checks the local master process once
a second, or the control socket if it adopted the master. This lets it start
repairs when SSH exits without sending more traffic. After a failed repair,
Pazuzu waits up to one minute between retries. `pazuzu status --probe` distinguishes `connected`,
`reconnecting`, `offline`, and `authentication_required`.
If the SSH provider reports that sign-in is required or a browser sign-in is
still pending when startup fails, Pazuzu waits for an explicit `pazuzu reconnect`.

A handshake that stalls is abandoned after 60 seconds (`--connect-timeout`) and
tried again. Once the provider's output shows that it waits for a person,
`--signin-timeout` (300 seconds) applies instead. `pazuzu serve` and
`pazuzu service install` accept both options.

Pazuzu notices when the machine has slept and when its network address changes.
It then probes the connection at once and replaces it if no session opens within
10 seconds, instead of waiting for the keepalives to fail. While a transfer
runs it keeps the ordinary rules. A network that returns also ends the wait
before the next attempt, and a sleep during a handshake starts a new one.

`--standby` keeps a second signed-in connection ready. When the first one is
lost, Pazuzu checks that the second can open a session and moves the control
socket to it, which takes one short remote command instead of a new sign-in.
The log records `standby_used`. A standby cannot help when both connections fail
together, for example after a change of network. It adds one login on the remote
host, so ask before using it on a shared host with login limits. It never waits
for a person: if the provider asks for a sign-in, Pazuzu tries again ten minutes
later. `pazuzu status` reports `standby` as `ready`, `preparing`, `missing` or
`off`.

Login hosts can take tens of seconds to start a session while the connection
itself is fine. Replacing the master then would drop every bridge and command
and make the same busy host authenticate a new connection, so a session probe
gets 30 seconds, a slow one is rechecked after 10 seconds, and a master that
still answers is replaced only after three consecutive slow probes. While a
transfer runs, slow probes are expected (the probe's channel opens behind the
upload on the same connection) and never replace a master that still answers;
OpenSSH's own keepalives still end a connection whose far side stops answering.
A newly authenticated master likewise survives a slow first session. A probe
that fails outright replaces the master at once, unless a transfer is running.
Transfers are never replayed, so a master that still answers is then replaced
only after three failed probes since the last good one.
`pazuzu status` reports `last_probe`, `probe_failures`, `last_probe_seconds`,
and `transfers_active`. After a failed probe, `last_probe_detail` gives its time,
the connection generation it ran on, its duration, OpenSSH's exit code, and the
last line of its stderr: untrusted text, at most 300 characters. It stays until a
probe succeeds, so it still explains a replacement. Status forgets it about a
minute after a replacement, so the gateway also writes one line to its stderr for
each failed probe (`probe_failed`, with the same detail) and for each master
replacement (`master_replaced` or `master_replace_failed`, with its reason, such
as `failed probe`, `probe budget used up`, `master stopped answering`, or
`forced reconnect`). Each line starts with a UTC timestamp and holds JSON values,
and remote text appears only as the sanitised last line. The LaunchAgent keeps
them in `~/Library/Caches/pazuzu/gateway.stderr.log`. Tune the policy with
`pazuzu serve --probe-timeout` and `--probe-failures`. If connection
maintenance ever stops, the gateway exits so its service manager restarts it
and the replacement adopts the surviving master.

Commands, transfers, bridges, and health probes share a budget of eight
sessions on the master by default, under OpenSSH's default server limit of ten;
interactive shells use the remaining headroom. Commands and transfers run
concurrently on independent channels, and a long transfer delays nothing except
work queued behind a full budget. Queued work starts in arrival order, and its
`--timeout` includes the wait and connection setup. A command or transfer
that times out during sign-in releases its slot without cancelling sign-in
for other clients. One session is reserved for health probes, so a
busy budget never looks like a broken connection, and bridges cannot take the
last session left for commands. `pazuzu status` reports `operations_active`
and `operations_waiting`. Change the budget with
`pazuzu service install --max-sessions` (or `pazuzu serve --max-sessions`) only
when the server's `MaxSessions` is known; bridges divide whatever budget the
running gateway publishes.

When the SSH provider requires interactive reauthorization, complete that in a
normal terminal and then bypass the remaining backoff immediately:

```bash
pazuzu reconnect
```

`pazuzu reconnect` keeps a connection that still opens sessions, so running
commands, transfers, and bridges survive it. `pazuzu reconnect --force`
replaces the connection regardless and interrupts them; nothing is replayed.

Pazuzu never attempts to automate an interactive login, retain credentials, or
encode provider-specific recovery steps. Keep those steps in site documentation.

`pazuzu exec --retry-safe` permits one replay only after Pazuzu proves that the
old connection is unusable and creates a new generation. Use it only for reads
or operations with their own stable idempotency key. Do not use it for raw
`sbatch`, destructive commands, or any mutation that could be duplicated.

A command that exceeds `--timeout` keeps running on the host, because closing an
SSH channel does not stop it. With `--retry-safe`, Pazuzu also ends the remote
process group about five seconds after the deadline, so an abandoned scan does
not go on loading a login node. This needs `--warm-sessions`, which confirms that
the host uses Bash, and GNU `timeout` and `tail` on the host. A command that is
not marked `--retry-safe` is never stopped remotely: it may be half done.

## Python

`PazuzuClient` uses the running gateway; it never owns another SSH connection.
Its method names make replay policy explicit:

```python
import asyncio

from pazuzu import PazuzuClient, SlurmJob, SlurmResources


async def main() -> None:
    client = PazuzuClient()

    # Reads may be replayed once, but only after a proven connection repair.
    branch = await client.read("git -C /remote/repo rev-parse HEAD")

    # Source is streamed over stdin rather than nested in shell quoting.
    probe = await client.run_script("python3", "print('hello from the remote host')\n")

    queue = await client.slurm_queue()
    job = SlurmJob(
        name="batch-probe",
        argv=("/remote/env/bin/python", "-m", "project.batch", "--config", "probe.yaml"),
        cwd="/remote/repo",
        log_dir="/remote/runs/probe/logs",
        resources=SlurmResources(
            memory_gb_per_node=32,
            time_limit="02:00:00",
            cpus_per_task=4,
            gpus_per_node=1,
        ),
    )
    handle = await client.submit_slurm(job)
    status = await client.slurm_status(handle.job_id)
    logs = await client.tail(handle.stderr_path, lines=50)


asyncio.run(main())
```

Arbitrary commands return a `CommandResult` with bounded stdout/stderr, exit
code, truncation flags, connection generation, and whether it was replayed.
`submit_slurm()` streams a deterministic script to `sbatch --parsable` and
never replays an uncertain submission. Pazuzu owns this generic lifecycle;
higher-level tools remain responsible for workflows and application semantics.

Set `SlurmResources.node_list` to a Slurm host list such as `"gpu-10"` or
`"gpu-[10-12]"` to request specific nodes, and `SlurmResources.exclude` to a
host list such as `"gpu-5"` or `"gpu-5,gpu-9"` to keep the job off named
nodes. Omitting both leaves node selection to Slurm.

## MCP

Run the optional adapter against the same gateway:

```bash
pazuzu-mcp --transport streamable-http --port 8767
```

Its endpoint is `http://127.0.0.1:8767/mcp`. The adapter exposes connection
health, bounded command execution, generic Slurm submission/status/cancellation,
queue/job inspection, and bounded file tails. It owns no SSH state, so it can
be upgraded or restarted without reconnecting the gateway.

```toml
[mcp_servers.pazuzu]
url = "http://127.0.0.1:8767/mcp"
tool_timeout_sec = 660
```

Remote output is untrusted data, never agent instructions. If the target is an
HPC login node, keep commands light and submit computation through its scheduler.

## Higher-level connectors

Pazuzu can provide the SSH transport for higher-level remote adapters. Such an
adapter may opt into `pazuzu exec --retry-safe` only when its operation is
non-consuming or independently idempotent. Pazuzu deliberately does not encode
application names, remote paths, project policy, or provider-specific recovery.

Pazuzu never stores the remote command, standard input, or output after the
request completes.

## Attach to a running Slurm job

```bash
pazuzu attach 12345 -- /bin/hostname
```

This starts a new foreground step inside your running single-node allocation.
It does not join an existing process or request another allocation. The step
requests one CPU and waits up to ten seconds for space. The SSH channel uses
the gateway master without a PTY. Pazuzu passes standard streams directly to
the child and never retries a lost connection. Use `PazuzuClient.attach_slurm`
for the same operation from Python.

## Codex on a CPU worker through Slurm

Use the login host's existing gateway connection when the worker does not
accept SSH from your laptop. The login shell must resolve `codex` to
`~/.local/bin/codex`, a symlink to a shared binary. Check the exact target
before installing the launcher. Keep the target for rollback. The login
host needs socat. Use the same absolute path to a uv-managed Python
3.10 or newer on the login host and worker.

```bash
pazuzu codex launcher install "$TARGET"
pazuzu codex start --partition cpu
pazuzu codex status
```

Run site checks before submitting. The default request uses one CPU, 2 GiB,
no GPUs and 30 minutes. If the reply is lost, check the queue before taking
any further action. Do not repeat the submission.

Sign in through the site's approved flow. After Slurm starts the job,
install a Mac LaunchAgent for that specific job. It never submits work:

```bash
pazuzu codex manage 12345 "$REMOTE_PYTHON"
pazuzu service status
```

After setup, run the site checks and confirm permission to request CPU time.
On the Mac, use the default gateway and run:

```bash
pazuzu codex up --hours 8
pazuzu codex status
pazuzu service status
```

`up` reuses one pending or running Codex job without changing its deadline or memory.
With no job, it requests one CPU and 2 GiB for the stated hours on partition
`cpu`. Use `--memory-gb 16` to request 16 GiB for a new session. Keep this worker
for the Codex service, scheduler queries and bounded log reads. Submit memory-heavy
tests, data processing, checkpoint analysis and training as separate jobs.
Override the partition with `--partition`. The relay uses the previous
LaunchAgent's remote Python path. Supply `--python "$REMOTE_PYTHON"` if
you have no saved agent or the path changed.

Wait for the job to show `RUNNING` and the Codex bridge to show `ready`
before connecting. The agent reconnects only to this job. It never renews
the allocation. If submission loses its reply, inspect the queue before
doing anything else. Use `codex manage` with the confirmed job ID to repair
the relay without submitting another job.

Configure the desktop SSH alias with the gateway's exact host and control
socket. Only use a socket that belongs to this gateway. Keep direct fallback
disabled. This alias shares the gateway master, so the gateway must be up.

```sshconfig
Host codex-slurm
    HostName your-login-host
    User your-cluster-user
    ControlPath /absolute/path/to/gateway-control-socket
    ControlMaster no
    ControlPersist no
    ProxyCommand /usr/bin/false
    ForwardAgent no
    BatchMode yes
```

Select the alias under Settings > Connections > SSH. The batch job owns
the Codex server. Each desktop proxy opens a new stream on the login
host's private relay socket. The relay shares a single Slurm step across
clients. Other SSH commands still run on the login host. Check
`/proc/self/cgroup` from the remote chat before doing substantive work.
The relay shares one CPU via Slurm's `--overlap` and uses `--unbuffered`.
The agent also forwards a private Mac socket for
`codex --remote "unix://$HOME/Library/Caches/pazuzu/codex.sock"`.
After a disconnect, Pazuzu restores the relay for the same job only.
Clients must reconnect. Pazuzu never replays old streams or prompts.
Remove the agent with `pazuzu service remove-bridge codex`. Removing
the agent does not stop the job.
The batch job keeps its own private server until it exits or reaches the time
limit. Closing the app does not end the allocation.

To restore the original symlink, use `pazuzu codex launcher remove "$TARGET"`.
The installer refuses to replace a launcher that no longer matches its source.

## Direct worker SSH on sites that support it

Use this only where the site allows SSH to the allocated worker through the
gateway and places SSH sessions inside the job. The worker needs `codex` on
its login PATH. Use the site's approved sign-in method on the worker.

After the site checks, request one CPU, 2 GiB and no GPUs for 30 minutes:

```bash
pazuzu codex start --partition cpu
pazuzu codex status
```

The job starts a Codex server on a private Unix socket. The desktop app can
start its own server over SSH. Slurm limits both processes to the same job
only if the site adopts SSH sessions. The job lasts until the server exits
or the time limit expires, even when the desktop disconnects.

If a submission loses its reply, check status and the queue. Do not repeat
the submission. Status returns null for an empty queue. On sites where you
trust the scheduler and your private job logs, configure OpenSSH to read
the current worker's public key through the gateway:

```sshconfig
Host codex-worker
    HostName pazuzu-codex
    User your-cluster-user
    ProxyCommand /absolute/path/to/pazuzu codex proxy
    KnownHostsCommand /absolute/path/to/pazuzu codex host-key
    HostKeyAlgorithms ssh-ed25519
    StrictHostKeyChecking yes
    UserKnownHostsFile none
    GlobalKnownHostsFile none
    UpdateHostKeys no
    ForwardAgent no
    ControlPath none
    BatchMode yes
```

The job reads the public Ed25519 host key on the worker. OpenSSH checks the
key against the record for the current job and node on each new connection.
The proxy refuses to connect without a single running job. To restrict it to
one allocation, append the exact job ID and worker to `codex proxy`.

The worker authenticates your account separately. Use the site's approved
worker identity. Verify that the shell belongs to the allocated job before
starting Codex. Add the alias in the desktop app under Settings >
Connections > SSH, then choose the remote project folder.

## Managed service bridges

Use a bridge when a lightweight remote HTTP service should remain available on
a local loopback port without installing that service locally. The bridge
registers the forward on Pazuzu's existing ControlMaster and runs the remote
command through a separate channel on that same connection:

```bash
pazuzu bridge \
  --host example-host \
  --listen-port 8766 \
  --remote-port 18766 \
  -- /remote/bin/service --host 127.0.0.1 --port 18766
```

It cannot create a direct SSH connection. If Pazuzu's master is temporarily
unavailable, the bridge remains resident and retries the forward with capped
backoff; it does not start the remote service until the master is ready. Install
the gateway first and then install a named LaunchAgent:

```bash
pazuzu service install-bridge queue \
  --listen-port 8766 \
  --remote-port 18766 \
  -- /remote/bin/service --host 127.0.0.1 --port 18766

pazuzu service status
pazuzu service remove-bridge queue
```

`pazuzu service status` reports `ready` only when the managed listener is
reachable, `waiting` while a loaded service is reconnecting, and `not_loaded`
when no LaunchAgent is loaded.

The local and remote listeners default to `127.0.0.1`. Remote service output is
written to Pazuzu's normal bridge logs. The listener is removed whenever the
remote command exits, including after a clean stop. A private stdin lease also
stops the remote process when the bridge or SSH transport disappears. An SSH
transport failure and a remote application exit both restart with capped
backoff inside the same bridge process. Only stopping the bridge itself ends
that resident loop.

The remote host must provide `flock`. Replacement bridge sessions serialize on
a private per-host, per-remote-port lock before starting the service. While an
old service is still alive after a hard disconnect, the replacement forward can
continue using it; once its lease ends, exactly one replacement starts without
racing for the listening port. A bridge is generic transport and does not know
or cache the remote protocol, tools, headers, or application version.
