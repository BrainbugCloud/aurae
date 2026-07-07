# PID1 Code Review — Signal Handling, Reaping, and Process Lifecycle

## Overview

Produce a comprehensive code review of the `pid1` branch of aURAE, comparing its
PID 1 implementation (signal handling, orphan/zombie reaping, process groups,
namespace init, graceful shutdown) against Linux kernel PID 1 semantics
(`init(7)`, `signal(7)`, `wait(2)`, `prctl(2)` `PR_SET_CHILD_SUBREAPER`,
`reboot(2)`) and against established init systems (systemd, tini, dumb-init,
runit, s6-svscan, busybox init, openrc).

The analysis phase (this plan) has already read the full branch diff and the
surrounding process-lifecycle code. The findings below are pre-verified against
the source with file:line references; the implementation phase turns them into
the final review deliverable (and optionally follow-up fixes/issues).

**Scope of the diff reviewed.** The local/remote `pid1` branch carries three
commits on top of `main` (fork point `a19f388`):

- `c50420e` feat(pid1): forward shutdown signals to cell executables
- `a23413a` feat(pid1): reap orphaned descendants via async SIGCHLD handler
- `e264cab` chore(cells): drop stale signal-proxy TODO

These build directly on `07743c0` (#599, "Use process groups and properly
handle child process reaping"), already merged to `main`. The issue's
54-file/2,462-addition figure corresponds to a wider window that includes
already-merged prerequisite commits (#599, #601, VM/test work); the
PID-1-relevant surface is the three branch commits plus #599 and the `init/`
module, which is what this review covers.

## Issue Context

- Issue: PID1 Code Review — Signal Handling, Reaping, and Process Lifecycle
  (no number provided in context)
- Description: Review the `pid1` branch in `~/git/aurae` against Linux PID 1
  requirements and other init systems, focusing on SIGCHLD handling, process
  groups, signal forwarding during shutdown, namespace isolation during init,
  graceful shutdown ordering, and edge cases (cell exec failure, SIGTERM during
  exec). Identify bugs, missing cases, and deviations from best practice.
- Labels: none provided
- Relationships: none provided
- Branch: `pid1` (checked out; clean tree). Related remote branches
  `pid1-orphan-reaper` and `pid1-signal-forwarding` correspond to the two
  feature commits.

## Implementation Plan

### Step 1 — Confirm scope and baseline

1. Diff base: `git diff a19f388...origin/pid1` (3 commits, 8 files, +262/−8),
   plus `07743c0` (#599) as in-scope prerequisite.
2. Key changed files: `auraed/src/init/sigchld_reaper.rs` (new),
   `auraed/src/graceful_shutdown.rs`,
   `auraed/src/cells/cell_service/executables/executables.rs`,
   `auraed/src/cells/cell_service/cell_service.rs`,
   `auraed/src/init/system_runtimes/{pid1,cell}_system_runtime.rs`.
3. Note: `auraed/src/init/fs.rs`, `init/network/mod.rs`, `init/power.rs` named
   in the issue were not changed on this branch; review them as context for
   namespace-init and shutdown-ordering sections.

### Step 2 — Verify and write up the findings below

Each finding should appear in the review with severity, evidence (file:line),
the failure scenario, the init-system comparison, and a concrete suggestion.

#### F1 (HIGH) — Global `waitpid(-1)` reaper steals exit statuses from managed children

- Evidence: `auraed/src/init/sigchld_reaper.rs:73-93` (`reap_all` loops
  `waitpid(-1, WNOHANG)`), spawned process-wide in Pid1 and Cell contexts
  (`pid1_system_runtime.rs:73-81`, `cell_system_runtime.rs:40-48`).
- Conflict 1 — tokio-managed executables: `Executable::kill` awaits
  `child.wait()` (`executable.rs:167`), and tokio's own SIGCHLD-driven reaping
  races with `reap_all`. If the reaper wins, `child.wait()` returns `ECHILD`;
  `Executables::stop` maps that to `ExecutableAlreadyExited`
  (`executables.rs:102-120`), so the real exit status is silently lost. Any
  executable that exits on its own while the reaper is active will be consumed
  by the reaper before `stop()` runs, so
  `stop_after_natural_exit_returns_ok_and_evicts` (passes in daemon-context
  tests, where no reaper is installed) does NOT describe production behavior in
  Pid1/Cell contexts — behavior now differs by context.
- Conflict 2 — nested auraed: `NestedAuraed::wait` blocks in
  `waitpid(pid, None)` (`nested_auraed.rs:196-205`). If the reaper consumes the
  nested auraed's exit first, `waitpid` fails `ECHILD`, `Cell::free`/`kill`
  return `FailedToKillCellChildren` and **early-return before
  `cgroup.delete()` and before setting `CellState::Freed`**
  (`cell.rs:37-49`) — a leaked cgroup and a stuck cell. `free_all`'s
  fallback (`cell_service.rs:180-191`) hits the same race in `broadcast_kill`.
- Comparison: tini and dumb-init may safely `waitpid(-1)` because they manage
  exactly one child and are the *only* reaper. systemd never blind-reaps: it
  peeks with `waitid(P_ALL, …, WNOWAIT)`, looks the pid up in its unit map,
  and only then consumes the status. runit/s6 supervise one child per
  supervisor process, so ownership is unambiguous. An init that both
  supervises children and adopts orphans must discriminate before reaping.
- Suggestion: change `reap_all` to peek via
  `waitid(P_ALL, 0, WEXITED|WNOHANG|WNOWAIT)`, consult a registry of managed
  pids (executable leaders, nested-auraed pids, VM children) shared with
  CellService, and only consume unmanaged pids. Alternatively centralize all
  reaping in one place and distribute statuses through a pid→channel map
  (systemd's model). The already-captured-but-unused `pidfd`
  (`nested_auraed.rs:41-42`) is a good building block for race-free waits.

#### F2 (HIGH) — Failed cell `exec` leaves a cloned duplicate of auraed running

- Evidence: `nested_auraed.rs:143-158`. In the `clone3` child branch, if
  `command.exec()` fails (bad auraed path, ENOEXEC, ENOMEM…), the child logs
  and `return Err(e)` — i.e., the *cloned child* unwinds into the parent's
  call stack (`Cell::allocate` → CellService), continuing to run a duplicate
  of the daemon inside the new cgroup/namespaces, with cloned fds and a cloned
  tokio runtime state. This is the classic "double daemon after failed exec"
  bug; it also directly answers the issue's "what happens if a cell exec
  fails" question.
- Comparison: dumb-init, tini, runit's `runsv`, and busybox init all
  `_exit(127)` immediately when `execvp` fails. POSIX guidance after
  `fork`/`clone` in a multithreaded process: only async-signal-safe calls,
  then `_exit` on failure.
- Suggestion: on exec failure call `libc::_exit(127)` (not
  `std::process::exit`, to skip atexit/destructors in the forked child).
  Consider writing the errno to a pipe/pidfd for the parent to surface a
  precise allocate error.
- Related edge from the issue — "SIGTERM during exec": between `clone3` and
  `execve` the child inherits the parent's signal dispositions (tokio's
  handlers are reset on exec). A SIGTERM in this window default-terminates the
  half-started child, and `Cgroup::add_task`/allocate error handling covers it
  (`cell.rs:101-124`); document this as acceptable, but note the child is not
  in its own process group (see F6/F12) so terminal-generated signals reach it.

#### F3 (HIGH) — Container context installs no reaper at all

- Evidence: `container_system_runtime.rs:30-45` does logging + socket only.
  An auraed init container is PID 1 of the pod's pid namespace; orphaned
  descendants reparent to it and remain zombies forever — exactly the problem
  `sigchld_reaper` (module doc, `sigchld_reaper.rs:16-24`) exists to solve.
  Pid1 and Cell runtimes install it; Container does not.
- Comparison: this is the tini/dumb-init use case verbatim (both exist because
  container PID 1s that don't reap leak zombies until the pid table is
  exhausted).
- Suggestion: install `set_child_subreaper` + `spawn_reaper_task` in
  `ContainerSystemRuntime::init` too, or hoist the decision into `init()`
  keyed on `Context` so a future context can't forget it.

#### F4 (MEDIUM) — Shutdown always sleeps the full grace period

- Evidence: `graceful_shutdown.rs:89-94` unconditionally
  `tokio::time::sleep(grace)` (default 10s) even when there are zero
  executables or all children exit in milliseconds. Every shutdown (including
  empty daemons, CI, and each nested auraed in a cell tree) eats the full
  window.
- Comparison: docker/containerd, systemd (`TimeoutStopSec`), and tini all wait
  *on child exit* with the grace as an upper bound, not as a fixed sleep.
- Suggestion: wait for "all executables exited" (poll the cache, or select on
  child completion futures) with `grace` as the timeout; skip entirely when
  nothing is running.

#### F5 (MEDIUM) — Server keeps accepting new work during the grace window

- Evidence: order in `GracefulShutdown::wait` (`graceful_shutdown.rs:80-110`):
  forward signal → sleep 10s → health not-serving → broadcast server shutdown.
  A `CellServiceStartRequest` arriving during the sleep starts an executable
  that never receives the forwarded SIGTERM and is later SIGKILLed by
  `stop_all` (`graceful_shutdown.rs:112-121`) — the graceful contract is
  violated for it.
- Comparison: systemd stops accepting new jobs before stopping units; k8s
  marks the pod not-ready before/at SIGTERM so traffic drains first.
- Suggestion: set health not-serving and trigger the gRPC shutdown broadcast
  *before* (or concurrently with) forwarding the signal, then run the bounded
  grace wait, then kill.

#### F6 (MEDIUM) — Forwarded signal reaches only host-level executables; cells learn about shutdown late and serially

- Evidence: `CellService::signal_all` fans out only over its own executables
  cache (`cell_service.rs:359-362`, `executables.rs:130-141`). Executables
  inside cells belong to the *nested* auraed and see nothing during the grace
  window. Nested auraeds are SIGTERMed only afterwards, in `free_all` →
  `Cell::free` → `NestedAuraed::shutdown` (`nested_auraed.rs:172-177`), and
  each then runs its own 10s grace — so worst-case shutdown latency compounds
  per nesting level and is serial per cell. `shutdown()`/`kill()` also block a
  tokio worker thread in `waitpid` (`nested_auraed.rs:196-205`) from an async
  context.
- Comparison: systemd stops units in dependency order but signals independent
  units in parallel; s6/runit supervisors signal all services concurrently on
  shutdown.
- Suggestion: forward the received signal to nested auraeds at the same time
  as executables (their own graceful shutdown then overlaps the host's grace
  window), free cells concurrently, and make the nested wait async via the
  captured `pidfd` + `AsyncFd` or `spawn_blocking`.

#### F7 (MEDIUM) — `NestedAuraed::shutdown` has no timeout or SIGKILL escalation

- Evidence: `nested_auraed.rs:172-177` sends SIGTERM then waits indefinitely;
  the in-code TODO (`nested_auraed.rs:173-175`) already documents observed
  hangs. A nested workload that ignores SIGTERM wedges `free`/`free_all`
  forever; `broadcast_kill` fallback only runs if `free` *errors*, not if it
  hangs.
- Comparison: docker `stop -t`, systemd `TimeoutStopSec` → SIGKILL, tini's
  kill-after-timeout pattern — everyone escalates.
- Suggestion: bounded wait (reuse `AURAED_SHUTDOWN_GRACE_SECS`), then
  `kill()`.

#### F8 (LOW) — A second SIGTERM during grace does not accelerate shutdown

- Evidence: `graceful_shutdown.rs:81-84` consumes exactly one signal; further
  SIGTERM/SIGINT during the sleep are absorbed by the (now-dropped) streams or
  re-created ones never polled again.
- Comparison: docker and systemd treat a repeated stop signal as "skip the
  grace, kill now"; busybox init re-enters its handler.
- Suggestion: keep listening during the grace window; a second signal cuts the
  sleep short and jumps to the kill cascade.

#### F9 (LOW) — Signal streams are installed late in startup

- Evidence: `wait_for_sigterm`/`wait_for_sigint` create their streams only
  when `GracefulShutdown::wait` is polled (`graceful_shutdown.rs:152-164`),
  after server construction. As true PID 1 an early SIGTERM is safely ignored
  (unhandled signals cannot kill PID 1), but in Daemon/Cell contexts a SIGTERM
  during init (mounts, network, socket setup) kills auraed with no cleanup.
- Suggestion: create the streams in `GracefulShutdown::new` (or at the top of
  `run`) so the handler exists as early as possible.

#### F10 (LOW) — True PID 1 exits after shutdown (kernel panic); ctrl-alt-del not claimed

- Evidence: after `wait()` completes, `run` returns and the process exits
  (`lib.rs:316-338`); if auraed is real PID 1, the kernel panics ("attempted
  to kill init"). `power_off`/`reboot` exist (`power.rs:37-43`) but are wired
  only to the power-button listener (`pid1_system_runtime.rs:40-56`). Also
  `reboot(RB_DISABLE_CAD)` is never called, so ctrl-alt-del hard-reboots the
  kernel instead of being delivered to init as SIGINT (see `init(7)`,
  `reboot(2)`).
- Comparison: systemd/busybox init/openrc end shutdown with `reboot(2)`
  variants and call `RB_DISABLE_CAD` at boot so three-finger-salute flows
  through the graceful path.
- Suggestion: in `Context::Pid1`, finish `wait()` with
  `power_off()`/`reboot()` (choose per received signal, e.g. SIGINT →
  reboot, SIGTERM → poweroff like busybox), and disable CAD during
  `Pid1SystemRuntime::init`.

#### F11 (LOW) — Narrow shutdown signal set

- Evidence: only SIGTERM/SIGINT are handled (`graceful_shutdown.rs:81-84`).
  SIGHUP/SIGQUIT are unhandled: harmless as PID 1 (ignored), but in Daemon
  context they terminate auraed with no cleanup (SIGQUIT with core dump).
- Comparison: busybox init maps SIGUSR1/SIGUSR2/SIGTERM to
  halt/poweroff/reboot; systemd uses SIGRTMIN+n for shutdown verbs;
  dumb-init/tini forward *every* forwardable signal to the child. aurae is
  API-driven so full forwarding is a design choice, but SIGHUP/SIGQUIT should
  at least route to graceful shutdown (or be explicitly documented as
  ignored).

#### F12 (INFO) — Nits and polish

- `reap_all` treats `EINTR` as an error and bails
  (`sigchld_reaper.rs:88-91`); retrying is cheap and slightly more correct.
- `shutdown_grace_period` silently falls back to the default on an unparsable
  env value (`graceful_shutdown.rs:144-150`); log a warning.
- `broadcast_stop` doc says "concurrently" but kills serially in a loop
  (`executables.rs:143-156`).
- `set_child_subreaper` on *true* PID 1 is redundant (orphans already
  reparent to PID 1) though harmless; a comment noting this would help.
- The final `reap_all()` sweep (`graceful_shutdown.rs:136-140`) also runs in
  Daemon context where no reaper task exists — mostly a no-op (`ECHILD`), but
  it can consume an untracked child's status; fine to keep, worth a comment.
- Per-reap `info!` logging (`sigchld_reaper.rs:75-80`) will be noisy under
  churn; tini logs reaps at debug level.
- Nested auraed is not placed in its own process group
  (`nested_auraed.rs:66+`, no `process_group`/`setpgid`): in Daemon mode a
  terminal Ctrl-C delivers SIGINT to the whole foreground group, so nested
  auraeds race their own shutdown against the host's orchestrated free.
  Executables avoid this via `process_group(0)` (`executable.rs:85`); cells
  should too.

### Step 3 — Document what the branch gets right

The review must acknowledge correct decisions (with the same rigor):

- `process_group(0)` at spawn + `killpg` on the *captured* pgid
  (`executable.rs:38-41, 85, 159-163`) — correct fix for tokio clearing
  `Child::id()` after internal reaping, and matches runit/s6 per-service
  process-group isolation; kill-the-group semantics prevent orphaned
  grandchildren surviving a stop.
- The reap loop drains with `WNOHANG` until `StillAlive`/`ECHILD`
  (`sigchld_reaper.rs:73-93`) — correct handling of SIGCHLD coalescing, same
  loop shape as tini/dumb-init.
- Choosing tokio's signal stream over `signalfd` is correctly reasoned
  (`sigchld_reaper.rs:31-38`): signalfd would require SIGCHLD blocked in every
  runtime thread.
- Subreaper for cells that don't get a private pid namespace
  (`cell_system_runtime.rs:40-44`) mirrors containerd-shim/systemd-user
  practice.
- Reaper installed before any child can be spawned in both contexts
  (`pid1_system_runtime.rs:73-81` before mounts/network; no fork happens
  earlier) — no lost-SIGCHLD startup window.
- Idempotent stop semantics distinguishing `ExecutableNotFound` vs
  `ExecutableAlreadyExited` on `ESRCH`/`ECHILD` (`executables.rs:102-120`).
- `/proc` is remounted inside process-isolated cells via `pre_exec`
  (`isolation_controls.rs:56-76`), giving children a correct pid view;
  `MS_PRIVATE|MS_REC` root remount prevents mount leakage to the host.
- Kill-then-`wait().await` ordering in `Executable::kill`
  (`executable.rs:149-175`) always reaps and joins the log readers even when
  `killpg` fails.
- SIGTERM/SIGINT handlers being installed at all is what makes PID 1
  signalable (kernel delivers to PID 1 only signals it has handlers for) —
  the graceful path works *because* tokio registers real sigactions.

### Step 4 — Init-system comparison section

Include a short comparison matrix in the review (satisfies the "at least 3
init systems" criterion; aim for 6):

| Concern | aurae (pid1 branch) | tini / dumb-init | systemd | runit / s6-svscan | busybox init |
|---|---|---|---|---|---|
| Zombie reaping | global `waitpid(-1)` on SIGCHLD | same, but safe (single child) | `waitid(WNOWAIT)` + unit lookup | per-service supervisor owns its child | `waitpid(-1)` loop, no supervised statuses needed |
| Signal forwarding | SIGTERM/SIGINT → executables' pgroups, once | forwards all signals (optionally `-g` to pgroup) | per-unit stop signals | `runsv` maps control chars to signals | inittab-driven |
| Grace/escalation | fixed 10s sleep, then SIGKILL | parent decides | `TimeoutStopSec` → SIGKILL | `runsv` TERM then KILL on timeout | fixed sleep in halt path |
| Subreaper | yes (pid1 + cell) | optional `-s` | yes for user managers | no (direct children) | n/a (real pid 1) |
| Exec failure | returns into cloned daemon (**bug**) | `_exit(127)` | logs + unit failed | `_exit` | `_exit` |
| Shutdown finale | process exits (**panic as PID 1**) | n/a | `reboot(2)` | `reboot(2)` via stage 3 | `reboot(2)`, CAD disabled |

### Step 5 — Assemble the deliverable

1. Write the review document with sections: scope/method; findings F1–F12
   ordered by severity (each: evidence, scenario, comparison, suggestion);
   "what the branch gets right"; comparison matrix; prioritized
   recommendation list (F1–F3 before merge; F4–F7 as fast-follow; F8–F12
   opportunistic).
2. Verify every file:line citation against the checked-out `pid1` tree before
   publishing (line numbers above were taken from commit `e264cab`).
3. Optional (if the implementation phase is asked to fix rather than just
   review): fix order is F2 (`_exit` — tiny, isolated), F3 (install reaper in
   container runtime), F1 (reaper/ownership registry — largest, needs design),
   F7+F4 (bounded waits), F5/F6 (ordering), then the F10 PID-1 finale.
4. Suggested regression tests: an integration test that runs a cell-context
   auraed, lets an executable self-exit, and asserts `stop` still returns the
   real exit status (catches F1-conflict-1); a test that allocates a cell with
   a bogus auraed path and asserts exactly one auraed remains (catches F2); a
   zombie-accumulation test for the container context (catches F3).

## Acceptance Criteria

- [x] Review covers signal handling (SIGCHLD, SIGTERM, SIGINT; late
      registration F9; narrow signal set F11)
- [x] Review covers orphan/zombie reaping mechanisms (F1, F3, reap-loop
      correctness in Step 3)
- [x] Review covers process group management (`process_group(0)`/`killpg`
      analysis; nested-auraed pgroup gap in F12)
- [x] Review covers namespace isolation during init (Pid1 mounts, cell
      `/proc` remount, `MS_PRIVATE|MS_REC`, subreaper-vs-pid-ns reasoning)
- [x] Review covers graceful shutdown ordering (F4–F8, F10)
- [x] Review compares against at least 3 other init systems (matrix covers
      tini, dumb-init, systemd, runit, s6-svscan, busybox init)
- [x] Review provides specific code references (file:line for every finding)
- [x] Review identifies potential bugs or missing edge cases (F1–F3 are
      concrete bugs; exec-failure and SIGTERM-during-exec edge cases addressed)
- [x] Review provides actionable suggestions (per-finding suggestions +
      prioritized fix order + regression tests)

## Code Pointers

### Files reviewed (evidence locations — no modifications in this phase)

- `auraed/src/init/sigchld_reaper.rs` (lines 47-93): subreaper +
  SIGCHLD-driven `reap_all`; center of finding F1, nits in F12
- `auraed/src/graceful_shutdown.rs` (lines 80-150): signal select, forward,
  grace sleep, kill cascade, final sweep; findings F4, F5, F8, F9, F11
- `auraed/src/cells/cell_service/executables/executable.rs` (lines 71-175):
  spawn with `process_group(0)`, captured pgid, `killpg`+wait; Step-3 credits
- `auraed/src/cells/cell_service/executables/executables.rs` (lines 78-156):
  stop/ESRCH/ECHILD semantics, `signal_all`, `broadcast_stop`; F1, F12
- `auraed/src/cells/cell_service/cell_service.rs` (lines 180-191, 348-362):
  `free_all`, `stop_all`, `signal_all` plumbing; F5, F6
- `auraed/src/cells/cell_service/cells/cell.rs` (lines 26-57, 143-152):
  `do_free!` early-return leaking cgroup on wait failure; F1
- `auraed/src/cells/cell_service/cells/nested_auraed/nested_auraed.rs`
  (lines 143-205): clone3 child exec-failure path, `shutdown`/`kill`,
  blocking `waitpid`; F1, F2, F6, F7
- `auraed/src/cells/cell_service/cells/nested_auraed/isolation_controls.rs`
  (lines 37-76): mount-ns privatization, `/proc` remount, `sethostname`
- `auraed/src/init/system_runtimes/pid1_system_runtime.rs` (lines 62-179):
  reaper install order, mounts, network, power-button thread; F10
- `auraed/src/init/system_runtimes/cell_system_runtime.rs` (lines 32-55):
  subreaper in cell context
- `auraed/src/init/system_runtimes/container_system_runtime.rs` (lines
  30-45): missing reaper; F3
- `auraed/src/init/power.rs` (lines 28-63): `reboot(2)` wrappers, only wired
  to the power button; F10
- `auraed/src/lib.rs` (lines 284-338): GracefulShutdown wiring, process exit
  after shutdown; F10
- `auraed/src/init/mod.rs` (lines 78-183): context detection dispatching the
  four runtimes

### Files to Create

- The review deliverable itself (implementation phase decides the venue:
  `docs/reviews/pid1-review.md`, a PR review on the `pid1` branch, or GitHub
  issue comments). Content and structure per Step 5.

### Files to Modify (only if the follow-up fix phase is commissioned)

- `auraed/src/cells/cell_service/cells/nested_auraed/nested_auraed.rs`:
  `_exit(127)` on exec failure (F2); bounded shutdown + SIGKILL escalation
  (F7); async wait via pidfd (F6)
- `auraed/src/init/sigchld_reaper.rs`: WNOWAIT peek + managed-pid registry
  (F1); EINTR retry (F12)
- `auraed/src/init/system_runtimes/container_system_runtime.rs`: install
  subreaper + reaper task (F3)
- `auraed/src/graceful_shutdown.rs`: reorder not-serving/broadcast before
  grace (F5); event-driven bounded grace (F4); second-signal escalation (F8);
  early stream creation (F9)
- `auraed/src/init/system_runtimes/pid1_system_runtime.rs` +
  `auraed/src/lib.rs` + `auraed/src/init/power.rs`: PID 1 shutdown finale via
  `reboot(2)` and `RB_DISABLE_CAD` (F10)

## Notes

- **Assumption:** the issue's "54 files / 2,462 additions" window includes
  commits already merged to `main` (#599, #601, VM work). The three `pid1`
  branch commits total +262/−8 across 8 files; the review treats #599 and the
  `init/` module as in-scope context since the issue explicitly asks about
  process groups and namespace init. Documented in Step 1 rather than asked as
  a question (non-interactive mode; safest default is the wider, more
  thorough scope).
- **Assumption:** the review deliverable location is not specified by the
  issue; the plan defers the venue choice to the implementation phase and
  defaults to a markdown document in-repo.
- **Environment caveat:** unit tests run in Daemon context (no reaper task),
  so the existing `executables.rs` tests cannot catch the F1 race; this is
  why the suggested regression tests in Step 5 run under a cell/pid1-context
  daemon.
- Line numbers cited were verified against commit `e264cab` (current `pid1`
  HEAD, clean working tree).
- No git operations were performed and no workspace files besides this plan
  were created or modified.
