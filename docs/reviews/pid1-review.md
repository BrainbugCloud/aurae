# PID 1 Code Review — Signal Handling, Reaping, and Process Lifecycle

**Branch:** `pid1` (HEAD `e264cab`, 3 commits on top of fork point `a19f388`)
**Reviewed against:** Linux PID 1 semantics (`init(7)`, `signal(7)`, `wait(2)`,
`prctl(2)` `PR_SET_CHILD_SUBREAPER`, `reboot(2)`) and established init systems
(systemd, tini, dumb-init, runit, s6-svscan, busybox init, openrc).

## Scope and method

The `pid1` branch carries three commits (+262/−8 across 8 files):

- `c50420e` feat(pid1): forward shutdown signals to cell executables
- `a23413a` feat(pid1): reap orphaned descendants via async SIGCHLD handler
- `e264cab` chore(cells): drop stale signal-proxy TODO

These build directly on `07743c0` (#599, "Use process groups and properly
handle child process reaping"), already merged to `main`. Because the branch's
behavior is inseparable from #599 and the `init/` module (context detection,
namespace init, power management), those are reviewed as in-scope context.
Every finding cites `file:line` evidence verified against the checked-out
`pid1` tree at `e264cab`.

Findings are ordered by severity: F1–F3 (HIGH) are concrete bugs that should
block merge; F4–F7 (MEDIUM) are behavioral gaps suitable for fast-follow;
F8–F11 (LOW) and F12 (INFO) are opportunistic polish.

---

## Findings

### F1 (HIGH) — Global `waitpid(-1)` reaper steals exit statuses from managed children

**Evidence:** `auraed/src/init/sigchld_reaper.rs:73-94` — `reap_all()` loops
`waitpid(-1, WNOHANG)`, consuming *every* reapable child in the process. The
reaper task is installed process-wide in both the Pid1 context
(`auraed/src/init/system_runtimes/pid1_system_runtime.rs:73-81`) and the Cell
context (`auraed/src/init/system_runtimes/cell_system_runtime.rs:41-49`).

`waitpid(-1)` is indiscriminate: it reaps orphans (the intended targets) but
also races with every other wait path in the process for *managed* children.

**Conflict 1 — tokio-managed executables.** `Executable::kill` awaits
`child.wait()` (`auraed/src/cells/cell_service/executables/executable.rs:167`),
and tokio's runtime performs its own SIGCHLD-driven reaping of spawned
children. If the global reaper wins the race, the kernel has already discarded
the status; `child.wait()` fails with `ECHILD`, which `Executables::stop` maps
to `ExecutableAlreadyExited`
(`auraed/src/cells/cell_service/executables/executables.rs:102-120`). The real
exit status is silently lost. Any executable that exits on its own while the
reaper is active will typically be consumed by the reaper before `stop()`
runs — so the unit test `stop_after_natural_exit_returns_ok_and_evicts`
(`executables.rs:218-262`), which passes in Daemon context where no reaper
task is installed, does **not** describe production behavior in Pid1/Cell
contexts. Behavior now differs by context, and callers of `stop` can no longer
distinguish "exited 0" from "exited 137".

**Conflict 2 — nested auraed.** `NestedAuraed::wait` blocks in
`waitpid(pid, None)`
(`auraed/src/cells/cell_service/cells/nested_auraed/nested_auraed.rs:196-205`).
If the reaper consumes the nested auraed's exit status first, that `waitpid`
fails with `ECHILD`, so `Cell::free`/`Cell::kill` return
`FailedToKillCellChildren` and **early-return before `cgroup.delete()` and
before setting `CellState::Freed`**
(`auraed/src/cells/cell_service/cells/cell.rs:37-53`, the `do_free!` macro's
`?` at line 44 precedes the cgroup delete at line 46 and the state transition
at line 53). Result: a leaked cgroup and a cell stuck in `Allocated` state.
The `free_all` fallback path (`auraed/src/cells/cell_service/cell_service.rs:180-191`,
`broadcast_free` then `broadcast_kill`) hits the same race in `broadcast_kill`,
since `kill()` also funnels into the same blocking `wait`.

**Failure scenario:** run auraed as a cell or PID 1, start an executable that
exits on its own (or free a cell whose nested auraed dies concurrently). The
SIGCHLD reaper drains the status; `stop`/`free` observe `ECHILD`; the exit
status is lost and, in the cell case, the cgroup leaks and the cell can never
be freed.

**Comparison:** tini and dumb-init may safely `waitpid(-1)` because they
manage exactly *one* child and are the *only* reaper in the process. systemd
never blind-reaps: it peeks with `waitid(P_ALL, …, WNOHANG|WNOWAIT)`, looks
the pid up in its unit map, and only then consumes the status (or lets the
unit-specific logic consume it). runit and s6 supervise one child per
supervisor process, so ownership is never ambiguous. An init that both
*supervises children* and *adopts orphans* must discriminate before reaping.

**Suggestion:** change `reap_all` to peek with
`waitid(P_ALL, 0, WEXITED | WNOHANG | WNOWAIT)`, consult a registry of managed
pids (executable process-group leaders, nested-auraed pids, VM children)
shared with `CellService`, and consume only unmanaged pids. Alternatively,
centralize all reaping in one place and distribute statuses through a
pid→channel map (systemd's model). The already-captured-but-unused `pidfd`
(`nested_auraed.rs:40-41`) is a good building block for race-free waits on
managed children (`waitid(P_PIDFD, …)` cannot steal from or be starved by the
global reaper).

### F2 (HIGH) — Failed cell `exec` leaves a cloned duplicate of auraed running

**Evidence:** `auraed/src/cells/cell_service/cells/nested_auraed/nested_auraed.rs:143-159`.
In the `clone3` child branch (`0 =>`), if `command.exec()` fails (bad auraed
path, `ENOEXEC`, `ENOMEM`, a failing `pre_exec` isolation hook…), the child
logs and `return Err(e)` — i.e. the *cloned child* unwinds back into the
parent's call stack (`Cell::allocate` → `CellService`), and continues running
as a duplicate of the daemon: same cloned fds (including the gRPC listener),
cloned tokio runtime state, inside the new cgroup/namespaces. This is the
classic "double daemon after failed exec" bug, and it directly answers the
issue's "what happens if a cell exec fails" question: today, you get two
auraeds.

**Comparison:** dumb-init, tini, runit's `runsv`, and busybox init all
`_exit(127)` immediately when `execvp` fails. POSIX guidance for the child of
`fork`/`clone` in a multithreaded process is: only async-signal-safe calls,
then `_exit` on failure — never unwind.

**Suggestion:** on exec failure call `libc::_exit(127)` (not
`std::process::exit`, which runs atexit handlers and destructors that belong
to the parent's cloned state). Optionally write the errno to a pipe or use
`CLOEXEC` pipe semantics so the parent can surface a precise allocate error
instead of a generic failure.

**Related edge case from the issue — "SIGTERM during exec":** between
`clone3` and `execve` the child inherits the parent's signal dispositions
(tokio's handlers are reset by exec). A SIGTERM landing in this window
default-terminates the half-started child; the allocate error paths around
`Cgroup::new`/`add_task` (`auraed/src/cells/cell_service/cells/cell.rs:101-124`)
kill and clean up on failure, so this is acceptable — but note the nested
auraed is *not* in its own process group (see F12), so terminal-generated
signals reach it in Daemon mode.

### F3 (HIGH) — Container context installs no reaper at all

**Evidence:** `auraed/src/init/system_runtimes/container_system_runtime.rs:30-45`
does logging + socket setup only. An auraed init container is PID 1 of the
pod's pid namespace; orphaned descendants reparent to it and remain zombies
forever — exactly the problem the reaper module exists to solve per its own
doc comment (`auraed/src/init/sigchld_reaper.rs:16-28`). The Pid1 and Cell
runtimes install subreaper + reaper task; the Container runtime does not.

**Failure scenario:** a workload in an auraed-init container double-forks (any
daemonizing process); the grandparent exits; the orphan reparents to auraed
and, on exit, sits as a zombie until the namespace pid table is exhausted.

**Comparison:** this is the tini/dumb-init use case verbatim — both exist
precisely because container PID 1s that don't reap leak zombies.

**Suggestion:** install `set_child_subreaper()` + `spawn_reaper_task()` in
`ContainerSystemRuntime::init` too — or hoist the decision into `init()`
(`auraed/src/init/mod.rs`) keyed on `Context`, so a future context can't
forget it.

### F4 (MEDIUM) — Shutdown always sleeps the full grace period

**Evidence:** `auraed/src/graceful_shutdown.rs:89-94` unconditionally
`tokio::time::sleep(grace)` (default 10s,
`DEFAULT_SHUTDOWN_GRACE_SECS` at line 38) even when there are zero executables
or all children exit within milliseconds. Every shutdown — including empty
daemons, CI runs, and *each nested auraed in a cell tree* — eats the full
window.

**Comparison:** docker/containerd (`stop --time`), systemd
(`TimeoutStopSec`), and tini all wait *on child exit* with the grace period as
an upper bound, not as a fixed sleep.

**Suggestion:** wait for "all executables exited" (select on child-completion
futures, or poll the executables cache) with `grace` as the timeout via
`tokio::time::timeout`; skip the wait entirely when nothing is running.

### F5 (MEDIUM) — Server keeps accepting new work during the grace window

**Evidence:** the order in `GracefulShutdown::wait`
(`auraed/src/graceful_shutdown.rs:80-121`) is: forward signal (line 87) →
sleep 10s (line 94) → health not-serving (lines 96-104) → broadcast server
shutdown (line 108). A `CellServiceStartRequest` arriving during the sleep
starts an executable that never receives the forwarded SIGTERM and is later
SIGKILLed by `stop_all` (lines 112-121) — the graceful contract is violated
for it.

**Comparison:** systemd stops accepting new jobs before stopping units;
Kubernetes marks the pod not-ready at/before SIGTERM so traffic drains before
processes are stopped.

**Suggestion:** set health not-serving and trigger the gRPC shutdown broadcast
*before* (or concurrently with) forwarding the signal, then run the bounded
grace wait, then kill.

### F6 (MEDIUM) — Forwarded signal reaches only host-level executables; cells learn about shutdown late and serially

**Evidence:** `CellService::signal_all`
(`auraed/src/cells/cell_service/cell_service.rs:355-362`) fans out only over
the service's own executables cache
(`auraed/src/cells/cell_service/executables/executables.rs:130-141`).
Executables running *inside cells* belong to the nested auraed and see nothing
during the grace window. Nested auraeds are SIGTERMed only afterwards, in
`free_all` → `Cell::free` → `NestedAuraed::shutdown`
(`nested_auraed.rs:172-178`), and each then runs its *own* 10s grace period —
so worst-case shutdown latency compounds per nesting level and is serial per
cell (the `do_free!` chain is synchronous). `shutdown()`/`kill()` also block a
tokio worker thread in `waitpid` (`nested_auraed.rs:196-205`) from an async
context.

**Comparison:** systemd stops units in dependency order but signals
independent units in parallel; s6/runit supervisors signal all services
concurrently on shutdown.

**Suggestion:** forward the received signal to nested auraeds at the same time
as host executables (their own graceful shutdown then overlaps the host's
grace window instead of following it), free cells concurrently, and make the
nested wait async via the captured `pidfd` + `AsyncFd` (or at minimum
`spawn_blocking`).

### F7 (MEDIUM) — `NestedAuraed::shutdown` has no timeout or SIGKILL escalation

**Evidence:** `nested_auraed.rs:172-178` sends SIGTERM then waits
indefinitely; the in-code TODO (lines 173-175) already documents observed
hangs under isolation. A nested workload that ignores SIGTERM wedges
`free`/`free_all` forever. The `broadcast_kill` fallback in `free_all`
(`cell_service.rs:180-191`) only runs after `broadcast_free` *returns* — it
does not help if `free` hangs rather than errors.

**Comparison:** docker `stop -t`, systemd `TimeoutStopSec` → SIGKILL, tini's
kill-after-timeout — every production init escalates.

**Suggestion:** bounded wait (reuse `AURAED_SHUTDOWN_GRACE_SECS`), then
`kill()`.

### F8 (LOW) — A second SIGTERM during grace does not accelerate shutdown

**Evidence:** `graceful_shutdown.rs:81-84` consumes exactly one signal; the
signal streams created in `wait_for_sigterm`/`wait_for_sigint` are dropped
once the select resolves, and nothing polls for further signals during the
grace sleep.

**Comparison:** docker and systemd treat a repeated stop signal as "skip the
grace period, kill now"; busybox init re-enters its handler on each delivery.

**Suggestion:** keep listening during the grace window; a second signal cuts
the sleep short and jumps straight to the kill cascade.

### F9 (LOW) — Signal streams are installed late in startup

**Evidence:** `wait_for_sigterm`/`wait_for_sigint` create their signal streams
only when `GracefulShutdown::wait` is first polled
(`graceful_shutdown.rs:152-164`), which happens after full server construction
(`auraed/src/lib.rs:284-319`). As true PID 1 an early SIGTERM is harmless
(the kernel drops signals PID 1 has no handler for), but in Daemon and Cell
contexts a SIGTERM arriving during init (mounts, network, socket setup) kills
auraed with default disposition and no cleanup.

**Suggestion:** create the streams in `GracefulShutdown::new` (or at the top
of `run`) so the handlers exist as early as possible.

### F10 (LOW) — True PID 1 exits after shutdown (kernel panic); ctrl-alt-del not claimed

**Evidence:** after `wait()` completes, `run` returns and the process exits
(`auraed/src/lib.rs:316-339`); if auraed is real PID 1, the kernel panics
("attempted to kill init"). `power_off`/`reboot` exist
(`auraed/src/init/power.rs:37-43`) but are wired only to the power-button
listener (`pid1_system_runtime.rs:40-56`). Additionally,
`reboot(RB_DISABLE_CAD)` is never called, so ctrl-alt-del triggers an
immediate hard kernel reboot instead of being delivered to init as SIGINT
(see `init(7)`, `reboot(2)`).

**Comparison:** systemd, busybox init, and openrc end shutdown with a
`reboot(2)` variant, and disable CAD at boot so the three-finger salute flows
through the graceful path.

**Suggestion:** in `Context::Pid1`, finish `wait()` with
`power_off()`/`reboot()` — choose per received signal, e.g. SIGINT → reboot,
SIGTERM → poweroff, matching busybox convention — and call
`reboot(RB_DISABLE_CAD)` during `Pid1SystemRuntime::init`.

### F11 (LOW) — Narrow shutdown signal set

**Evidence:** only SIGTERM and SIGINT are handled
(`graceful_shutdown.rs:81-84`). SIGHUP and SIGQUIT are unhandled: harmless as
PID 1 (ignored by the kernel), but in Daemon context they terminate auraed
with no cleanup — SIGQUIT with a core dump.

**Comparison:** busybox init maps SIGUSR1/SIGUSR2/SIGTERM to
halt/poweroff/reboot; systemd uses SIGRTMIN+n for shutdown verbs;
dumb-init/tini forward *every* forwardable signal to the child. aurae is
API-driven, so full forwarding is a legitimate design choice — but
SIGHUP/SIGQUIT should at least route to graceful shutdown, or be explicitly
documented as ignored.

### F12 (INFO) — Nits and polish

- `reap_all` treats `EINTR` as a hard error and bails
  (`sigchld_reaper.rs:88-91`); retrying is cheap and slightly more correct.
- `shutdown_grace_period` silently falls back to the default on an unparsable
  env value (`graceful_shutdown.rs:144-150`); log a warning.
- `broadcast_stop`'s doc says "concurrently" but it kills serially in a loop
  (`executables.rs:143-156`).
- `set_child_subreaper` on *true* PID 1 is redundant (orphans already reparent
  to PID 1); harmless, but a comment noting this would help readers.
- The final `reap_all()` sweep (`graceful_shutdown.rs:136-140`) also runs in
  Daemon context where no reaper task exists — mostly a no-op (`ECHILD`), but
  it can consume an untracked child's status; fine to keep, worth a comment.
- Per-reap `info!` logging (`sigchld_reaper.rs:76-81`) will be noisy under
  churn; tini logs reaps at debug level.
- The nested auraed is not placed in its own process group
  (`nested_auraed.rs:65-168` — no `process_group`/`setpgid` around the
  `clone3`): in Daemon mode a terminal Ctrl-C delivers SIGINT to the whole
  foreground group, so nested auraeds race their own shutdown against the
  host's orchestrated free. Executables avoid exactly this via
  `process_group(0)` (`executable.rs:85`); cells should too.

---

## What the branch gets right

Reviewed with the same rigor, these decisions are correct and worth keeping:

- **`process_group(0)` at spawn + `killpg` on the captured pgid**
  (`executable.rs:38-41, 85, 150-163`) — the correct fix for tokio clearing
  `Child::id()` after internal reaping, and it matches runit/s6 per-service
  process-group isolation. Kill-the-group semantics prevent orphaned
  grandchildren from surviving a stop.
- **The reap loop drains with `WNOHANG` until `StillAlive`/`ECHILD`**
  (`sigchld_reaper.rs:73-94`) — correct handling of SIGCHLD coalescing; same
  loop shape as tini and dumb-init.
- **Choosing tokio's signal stream over `signalfd` is correctly reasoned**
  (`sigchld_reaper.rs:30-36`): signalfd would require SIGCHLD blocked in every
  runtime thread, which `#[tokio::main]` makes impractical.
- **Subreaper in cell contexts without a private pid namespace**
  (`cell_system_runtime.rs:41-49`) mirrors containerd-shim and systemd
  user-manager practice.
- **Reaper installed before any child can be spawned** in both contexts
  (`pid1_system_runtime.rs:73-81`, before mounts/network; nothing forks
  earlier) — no lost-SIGCHLD startup window.
- **Idempotent stop semantics** distinguishing `ExecutableNotFound` (cache
  miss) from `ExecutableAlreadyExited` (`ESRCH`/`ECHILD`)
  (`executables.rs:102-120`).
- **`/proc` remounted inside process-isolated cells via `pre_exec`**
  (`isolation_controls.rs:56-72`), giving children a correct pid view; the
  `MS_PRIVATE | MS_REC` root remount (`isolation_controls.rs:43-53`) prevents
  mount leakage to the host.
- **Kill-then-`wait().await` ordering in `Executable::kill`**
  (`executable.rs:149-175`) always reaps the child and joins the log-reader
  tasks even when `killpg` fails, preventing fd and task leaks.
- **Installing SIGTERM/SIGINT handlers at all is what makes PID 1
  signalable** — the kernel delivers to PID 1 only signals it has handlers
  for; the graceful path works *because* tokio registers real sigactions.

---

## Init-system comparison matrix

| Concern | aurae (`pid1` branch) | tini / dumb-init | systemd | runit / s6-svscan | busybox init |
|---|---|---|---|---|---|
| Zombie reaping | global `waitpid(-1)` on SIGCHLD | same, but safe (single child, sole reaper) | `waitid(WNOWAIT)` peek + unit lookup | per-service supervisor owns its child | `waitpid(-1)` loop; no supervised statuses to protect |
| Signal forwarding | SIGTERM/SIGINT → executables' pgroups, once | forwards all signals (optionally `-g` to pgroup) | per-unit stop signals | `runsv` maps control commands to signals | inittab-driven |
| Grace/escalation | fixed 10s sleep, then SIGKILL | parent decides | `TimeoutStopSec` → SIGKILL | `runsv` TERM then KILL on timeout | fixed sleep in halt path |
| Subreaper | yes (pid1 + cell; container missing — F3) | optional `-s` | yes for user managers | no (direct children) | n/a (real pid 1) |
| Exec failure | returns into cloned daemon (**bug — F2**) | `_exit(127)` | logs + marks unit failed | `_exit` | `_exit` |
| Shutdown finale | process exits (**panic as PID 1 — F10**) | n/a | `reboot(2)` | `reboot(2)` via stage 3 | `reboot(2)`, CAD disabled |

---

## Prioritized recommendations

**Before merge (HIGH):**

1. **F2** — `_exit(127)` on exec failure. Tiny, isolated, closes the
   double-daemon hole.
2. **F3** — install subreaper + reaper task in the container runtime (or hoist
   into `init()` keyed on `Context`).
3. **F1** — reaper/ownership discrimination (`WNOWAIT` peek + managed-pid
   registry, or centralized reaping with status distribution). Largest item;
   needs a small design pass. Until it lands, exit statuses and cell freeing
   are unreliable in Pid1/Cell contexts.

**Fast-follow (MEDIUM):** F7 (bounded nested shutdown + SIGKILL escalation),
F4 (event-driven bounded grace), F5 (stop accepting work before the grace
window), F6 (parallel, overlapping cell shutdown; async wait via pidfd).

**Opportunistic (LOW/INFO):** F8 (second-signal escalation), F9 (early stream
creation), F10 (PID 1 `reboot(2)` finale + `RB_DISABLE_CAD`), F11 (broader
signal set or documented policy), F12 nits.

**Suggested regression tests:**

- An integration test that runs a cell-context auraed, lets an executable
  self-exit, and asserts `stop` still returns the real exit status — catches
  F1 conflict 1. (The existing `stop_after_natural_exit_returns_ok_and_evicts`
  runs in Daemon context with no reaper and cannot catch it.)
- A test that allocates a cell with a bogus auraed path and asserts exactly
  one auraed process remains — catches F2.
- A zombie-accumulation test for the container context (spawn a double-forking
  child, assert no zombies after the grandparent exits) — catches F3.
