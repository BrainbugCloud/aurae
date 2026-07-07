# Fix PID 1 HIGH Findings from Code Review

## Overview

The code review committed at `2a5ba9d` (`docs/reviews/pid1-review.md`) found
three HIGH-severity bugs on the `pid1` branch that block merge:

- **F1** — the global `waitpid(-1, WNOHANG)` reaper in
  `sigchld_reaper::reap_all()` indiscriminately consumes exit statuses,
  racing tokio-managed `child.wait()` calls and the blocking
  `waitpid(pid, None)` in `NestedAuraed::wait`. A stolen status surfaces as
  `ECHILD`, which loses real exit statuses for executables and — worse —
  makes `Cell::free`/`Cell::kill` early-return before `cgroup.delete()`,
  leaking the cgroup and leaving the cell stuck in `Allocated`.
- **F2** — in the `clone3` child branch of `NestedAuraed::new`, a failed
  `command.exec()` does `return Err(e)`, so the *cloned child* unwinds back
  into the parent's call stack and keeps running as a duplicate auraed
  (cloned gRPC listener fds, cloned runtime state) inside the new
  namespaces. Classic "double daemon after failed exec".
- **F3** — `ContainerSystemRuntime::init` installs neither
  `set_child_subreaper()` nor the reaper task, so an auraed init container
  (PID 1 of the pod's pid namespace) accumulates zombies forever.

This plan fixes all three, in order F2 → F3 → F1 (smallest/most-critical
first, largest/design-heavy last), each as its own commit with regression
tests. No pushes to remote; local commits only on branch `pid1`.

## Issue Context

- Issue: "Fix PID 1 HIGH Findings from Code Review" (no number provided in
  context)
- Description: fix the 3 HIGH findings (F1, F2, F3) from
  `docs/reviews/pid1-review.md`; minimal, targeted fixes; no regressions;
  add regression tests; commit locally with clear messages.
- Labels: none provided
- Repo: `/opt/data/home/git/aurae` (branch `pid1`, HEAD `2a5ba9d`)

## Implementation Plan

### Step 1 — Fix F2: `_exit(127)` on exec failure in the clone3 child

**File:** `auraed/src/cells/cell_service/cells/nested_auraed/nested_auraed.rs`
(lines 143–159, the `0 =>` child branch of `match unsafe { clone.call() }?`).

Current code in the child branch:

```rust
let e = command.exec();
error!("Unexpected exit from child command: {e:#?}");
Err(e)
```

Change to terminate the child immediately instead of unwinding into the
parent's cloned stack:

```rust
let e = command.exec();
// exec only returns on failure. We are the cloned child of a
// multithreaded daemon: unwinding into the parent's cloned stack
// would leave a duplicate auraed running (cloned gRPC listener,
// cloned runtime state). Report and die, never return.
// _exit (not std::process::exit): no atexit handlers, no
// destructors — those belong to the parent's cloned state.
error!("exec of nested auraed failed: {e:#?}");
unsafe { libc::_exit(127) }
```

Details:

- Use `nix::libc::_exit` (add `libc` to the existing `nix::` import in the
  file — `nix` 0.29 re-exports `libc`, and the file already imports
  `nix::libc::SIGCHLD`). `_exit` returns `!`, so the child arm still
  type-checks against the parent arm's `io::Result<Self>` (the match arm
  diverges).
- The `error!` before `_exit` is best-effort: the child is a fresh copy of
  a multithreaded process, so allocating in the tracing path is not strictly
  async-signal-safe. Acceptable trade-off (dumb-init/tini also print before
  `_exit`); if we want to be strict, replace with a raw
  `write(2, ...)` of a static message. Decision: keep `error!` for
  diagnosability, note the caveat in a comment.
- This same branch also covers `pre_exec` hook failures
  (`isolation.isolate_process` / `isolate_network`): `Command::exec`
  returns the `pre_exec` error, so the `_exit(127)` path handles them too.
  Audit the child branch to confirm there is no other early-`?`/`return`
  between `clone.call() == 0` and `exec()` — currently there is none (the
  `pre_exec` closure registration itself is infallible).
- 127 matches the shell/init convention for "command not found /
  exec failure" and what tini, dumb-init, runit, and busybox init do.

**Parent-side note (optional, keep minimal):** with `CLONE_VFORK`, the
parent resumes once the child execs *or exits*, so on exec failure the
parent gets a valid pid of an already-dead child. The subsequent
`Cgroup::new`/`add_task` in `Cell::allocate`
(`auraed/src/cells/cell_service/cells/cell.rs:101-124`) fails and the
allocate error path cleans up. Do not add errno-pipe plumbing in this pass
(review lists it as optional); record as a possible follow-up.

**Test (regression for F2):** in the `nested_auraed.rs` (or `cell.rs`)
test module, gated with the existing `skip_if_not_root!` /
`skip_if_seccomp!` macros from `test_helpers`:

- Set `AURAED_RUNTIME` with a bogus `auraed` path (e.g.
  `/nonexistent/auraed-{uuid}`), call `NestedAuraed::new` (or
  `Cell::allocate` with such a runtime).
- Assert the call completes (does not hang) and that **no process running
  our unique `--socket` path argument exists** afterwards — scan
  `/proc/*/cmdline` for the unique socket string; only zero *running*
  matches allowed (a transient zombie is fine — the parent/global reaper
  collects it).
- Before the fix, the cloned child would unwind and keep running (a second
  process with the daemon's state); after the fix it `_exit(127)`s.
- Caveat: `AURAED_RUNTIME` is a process-wide `OnceLock` shared across tests
  in the same binary — either mark the test `#[ignore]`-with-comment if it
  conflicts with `test_cant_unfree` (which sets the default runtime), or
  run the check via a spawned helper. Simplest robust option: follow the
  existing pattern in `cell.rs::tests` and set the runtime *once* with a
  bogus path in a dedicated test binary/module, or use
  `AURAED_RUNTIME.get_or_init` semantics carefully. If contention proves
  unavoidable, test `NestedAuraed::new` directly (it reads the runtime but
  a bogus-path runtime doesn't break other cell tests only if isolated) —
  resolve at implementation time; worst case, mark the F2 test `#[ignore]`
  and wire it to `make test-all`.

**Commit:** `fix(cells): _exit(127) in clone3 child when exec fails`

### Step 2 — Fix F3: hoist subreaper + reaper install into `init()` keyed on `Context`

**Files:**
- `auraed/src/init/mod.rs`
- `auraed/src/init/system_runtimes/pid1_system_runtime.rs` (lines 73–81,
  remove)
- `auraed/src/init/system_runtimes/cell_system_runtime.rs` (lines 41–49,
  remove)
- `auraed/src/init/system_runtimes/container_system_runtime.rs` (gets
  covered by the hoist; no per-runtime code)

Take the review's "better" option: one decision point so a future context
can't forget the reaper.

1. Add to `auraed/src/init/mod.rs`:

```rust
impl Context {
    /// Contexts where auraed acts as init of a pid namespace (or subreaper
    /// of a cell) and must adopt + reap orphaned descendants.
    fn needs_reaper(self) -> bool {
        matches!(self, Context::Pid1 | Context::Cell | Context::Container)
    }
}

fn install_reaper(context: Context) -> Result<(), SystemRuntimeError> {
    if !context.needs_reaper() {
        return Ok(());
    }
    // On true PID 1 the subreaper prctl is redundant (orphans already
    // reparent to us) but harmless; in Cell/Container contexts it is what
    // makes orphans land on us.
    sigchld_reaper::set_child_subreaper().map_err(|e| {
        SystemRuntimeError::Other(anyhow!(
            "{context:?}: set_child_subreaper failed: {e}"
        ))
    })?;
    sigchld_reaper::spawn_reaper_task()?;
    info!("Registered child subreaper and SIGCHLD reaper ({context:?})");
    Ok(())
}
```

2. Call it from `init()` (mod.rs:79-100) after `init_with_runtimes`
   succeeds, before returning the stream:

```rust
match init_result {
    Ok(stream) => {
        if let Err(e) = install_reaper(context) {
            panic!("Failed to initialize: {e:?}");
        }
        (context, stream)
    }
    Err(e) => panic!("Failed to initialize: {e:?}"),
}
```

   Ordering rationale (must be captured in a comment): the runtimes fork no
   children (mounts, network setup, and the power-button *thread* are not
   processes), and gRPC serving — the only source of children — starts
   after `init()` returns. Installing after runtime init therefore keeps
   the review-praised "reaper before any child can be spawned" invariant
   while letting each runtime's `logging::init` run first so the reaper's
   `info!` lines are not lost. Alternative (install before dispatch) loses
   log lines for no safety gain — rejected.

   Note: `install_reaper` is deliberately *not* inside
   `init_with_runtimes`, so the existing mock-based dispatcher test
   (`init_should_call_matching_system_runtime`) keeps working without a
   real signal handler being installed in the test process.

3. Delete the duplicated install blocks (and now-unused `sigchld_reaper` /
   `anyhow` imports where applicable) from `pid1_system_runtime.rs` and
   `cell_system_runtime.rs`. `sigchld_reaper` stays `pub(crate)` for
   `graceful_shutdown.rs`'s final sweep.

4. Also update the doc comment in `sigchld_reaper.rs` (lines 16–28) to say
   the install decision now lives in `init::install_reaper` keyed on
   `Context`.

**Tests (regression for F3):**

- Unit test in `mod.rs::tests`: `needs_reaper` returns true for
  `Pid1`/`Cell`/`Container`, false for `Daemon`. This is the cheap guard
  that a future context variant makes an explicit decision (exhaustive
  `matches!` + test).
- Zombie-reap integration test (in `sigchld_reaper.rs` tests or a new
  `#[tokio::test]`): spawn a short-lived child with
  `std::process::Command` (std does **not** auto-reap on drop), drop the
  handle, call `sigchld_reaper::spawn_reaper_task()` (or directly exercise
  `reap_all()` after the child exits), and poll until `/proc/<pid>` is gone
  or shows non-zombie — asserting the reap path works in the exact
  configuration the container context now gets. Keep it independent of
  namespaces so it runs unprivileged. (A true pid-namespace
  double-fork test needs root; if added, gate with `skip_if_not_root!` and
  `skip_if_seccomp!`.)
- Note: `spawn_reaper_task` says "call exactly once per process" — tests
  must not install it twice in one test binary; prefer testing `reap_all`
  directly plus one task-based test, or serialize via a shared test lock.

**Commit:** `fix(init): install subreaper + reaper for all init-like contexts via shared install_reaper`

### Step 3 — Fix F1: managed-pid registry + `waitid(WNOWAIT)` peek in the reaper

This is the design-heavy item. Chosen design: **option (a)** from the
review — peek before reaping, consult a managed-pid registry, consume only
unmanaged pids. Option (b) (centralize all reaping, distribute statuses via
pid→channel map) is rejected for this pass: it would require replacing
tokio's internal `Child::wait` reaping wholesale, a far larger and riskier
change. Record option (b) as the long-term direction in module docs.

#### 3a. New module: managed-pid registry

**File to create:** `auraed/src/pid_registry.rs` (crate root, so both
`init::sigchld_reaper` and the `cells` tree can use it without layering
knots; register in `auraed/src/lib.rs` as `pub(crate) mod pid_registry;`).

```rust
/// Pids owned by an in-process supervisor (tokio-managed executables,
/// nested auraeds). The global SIGCHLD reaper must not consume their exit
/// statuses; owners wait on them explicitly.
static MANAGED_PIDS: Mutex<HashSet<i32>> = Mutex::new(HashSet::new());
// (HashSet::new is not const — use OnceLock<Mutex<HashSet<i32>>> or
// LazyLock, matching the crate's MSRV/toolchain. LazyLock preferred if
// toolchain ≥1.80, which the 2024-edition workspace satisfies.)

/// RAII guard: unregisters the pid on drop.
pub(crate) struct ManagedPid(Pid);
impl Drop for ManagedPid { /* remove from set */ }

/// Run `spawn` while holding the registry lock and register the resulting
/// pid before releasing. Closes the race where a child exits (SIGCHLD →
/// reaper sweep) after `spawn` returns but before its pid is registered:
/// the reaper's sweep takes the same lock, so it cannot observe the child
/// as unmanaged during this window.
pub(crate) fn register_spawn<T, E>(
    spawn: impl FnOnce() -> Result<T, E>,
    pid_of: impl FnOnce(&T) -> Option<Pid>,
) -> Result<(T, Option<ManagedPid>), E> { ... }

/// For the reaper: is this pid owned by a supervisor?
/// Takes the same lock as register_spawn — see lock-ordering note below.
pub(crate) fn lock() -> MutexGuard<'static, HashSet<i32>> { ... }
```

Lock discipline: plain `std::sync::Mutex`, held only for O(set-size)
operations plus the (fast, non-blocking) spawn syscall in
`register_spawn`, and for the WNOHANG-only sweep in `reap_all`. No await
points while held (reaper task and spawn paths are synchronous code inside
async fns — verify no `.await` sneaks inside the guard scope).

#### 3b. Register the two managed-child kinds

1. **Tokio-managed executables** —
   `auraed/src/cells/cell_service/executables/executable.rs`:
   - In `Executable::start` (line 93, `command.spawn()?`), wrap the spawn
     via `pid_registry::register_spawn` and store the returned
     `Option<ManagedPid>` guard in a new private field on `Executable`
     (next to the existing `pid: Option<Pid>` captured at line 94).
   - In `Executable::kill` (line 167), after `child.wait().await?` returns,
     drop the guard (`self.managed_pid = None;`) — the status has been
     consumed by tokio; the pid may now be recycled by the kernel, so it
     must leave the registry immediately (a stale entry would make the
     reaper skip an unrelated future orphan with the same pid).
   - `Executable` has no manual `Drop`; the guard field's own `Drop`
     handles eviction when an executable is dropped without `kill` (tokio's
     `kill_on_drop(true)` orphan-queue reaping tolerates the global reaper
     winning that race — it ignores `ECHILD` — so unregistering at drop is
     safe).

2. **Nested auraeds** —
   `auraed/src/cells/cell_service/cells/nested_auraed/nested_auraed.rs`:
   - In `NestedAuraed::new`, wrap `clone.call()` + pid capture in
     `register_spawn` (the parent arm returns the pid; the child arm never
     returns post-F2-fix, so the closure only completes in the parent).
     Note `CLONE_VFORK` suspends the parent until exec/exit — holding the
     mutex across that window is bounded by exec latency; acceptable, but
     document it. If we prefer not to hold the lock across vfork, an
     equivalent alternative: take the lock, `clone.call()`, insert pid,
     release — same thing; the suspension *is* the spawn. Keep as is.
   - Store the `ManagedPid` guard as a field on `NestedAuraed`.
   - In `NestedAuraed::wait` (lines 196–205), after `waitpid(pid, None)`
     returns a terminal status (`Exited`/`Signaled`), drop the guard.
     With the registry in place, the global reaper can no longer steal this
     status, so the existing `ECHILD → Err` behavior in `wait` becomes the
     genuinely-exceptional case again and `Cell::free`'s `do_free!` chain
     (cgroup delete + `CellState::Freed`) is no longer skipped
     spuriously.

#### 3c. Rework `reap_all()` to peek-then-consume

**File:** `auraed/src/init/sigchld_reaper.rs` (lines 73–94).

```rust
pub(crate) fn reap_all() {
    let managed = pid_registry::lock();
    loop {
        // Peek without consuming: WNOWAIT leaves the zombie in place.
        match waitid(Id::All, WaitPidFlag::WEXITED | WaitPidFlag::WNOHANG | WaitPidFlag::WNOWAIT) {
            Ok(WaitStatus::StillAlive) => return,
            Ok(status) => {
                let pid = status.pid().expect("non-StillAlive has pid");
                if managed.contains(&pid.as_raw()) {
                    // Owned by a supervisor (tokio child.wait or
                    // NestedAuraed::wait). Leave the status for the owner.
                    // waitid(P_ALL) would keep returning this same zombie,
                    // so end the sweep; the owner's reap triggers no new
                    // SIGCHLD, but any *new* zombie does, restarting us.
                    return;
                }
                // Unmanaged orphan: consume it (targeted, not -1).
                match waitpid(pid, Some(WaitPidFlag::WNOHANG)) {
                    Ok(WaitStatus::Exited(p, code)) => info!(...),
                    Ok(WaitStatus::Signaled(p, sig, core)) => info!(...),
                    // Someone else won a legal race (shouldn't happen for
                    // unmanaged pids, but harmless): keep sweeping.
                    Err(Errno::ECHILD) | Ok(_) => {}
                    Err(Errno::EINTR) => continue, // also fixes F12 nit
                    Err(e) => { error!("targeted reap of {pid} failed: {e}"); return; }
                }
            }
            Err(Errno::ECHILD) => return,
            Err(Errno::EINTR) => continue,
            Err(e) => { error!("waitid peek in reaper failed: {e}"); return; }
        }
    }
}
```

Implementation notes:

- `nix` 0.29 (workspace pin, `process` feature already enabled) provides
  `nix::sys::wait::waitid`, `Id::All`, and `WaitPidFlag::{WEXITED,
  WNOWAIT}`. Extend the existing `use nix::sys::wait::…` import.
- **Known, documented limitation (head-of-line):** if the peeked zombie is
  managed, the sweep stops — unmanaged zombies "behind" it are not reaped
  until the owner consumes the managed status (owners do so promptly:
  tokio reaps on wait/drop; `NestedAuraed::wait` runs during
  free/kill/shutdown). The one lingering case is a nested auraed that dies
  on its own with no `free()` call — it sits as a zombie exactly as it did
  before the reaper existed (no regression), and pauses orphan reaping
  while it lingers. Mitigation belongs to the F6/F7 fast-follow: async
  monitoring of the already-captured `pidfd`
  (`nested_auraed.rs:40-41`, `waitid(P_PIDFD, …)` + `AsyncFd`) so the
  owner reaps promptly and updates cell state. Write this into the module
  doc so it isn't rediscovered as a bug.
- Update the module doc comment (lines 16–36) for the new
  peek/registry design, and note that `graceful_shutdown.rs:140`'s final
  sweep uses the same discriminating logic (its semantics improve for
  free: it can no longer steal a status the shutdown path still wants).
- The registry lock is held across the whole sweep — cheap
  (WNOHANG-only) and required for atomicity against `register_spawn`.

#### 3d. F1 regression tests

- **Executable self-exit with active reaper** (catches Conflict 1) — in
  `executables.rs` tests or a new integration test: install the reaper
  task (`spawn_reaper_task()` in a `#[tokio::test]`), start an executable
  that exits immediately (`true`), wait until it is a zombie or gone, then
  `stop()` and assert it returns `Ok` with the *real* exit status — not
  `ExecutableAlreadyExited`. Before the fix this flakes/fails because the
  reaper steals the status; after, the registry shields it. (The existing
  `stop_after_natural_exit_returns_ok_and_evicts` keeps covering the
  no-reaper Daemon context.) Respect the "spawn_reaper_task once per
  process" constraint: put reaper-active tests in their own test file
  (integration test under `auraed/tests/`, which builds a separate binary)
  to avoid double-install across unit tests sharing one process.
- **Nested-auraed status not stolen** (catches Conflict 2) — root-gated
  (`skip_if_not_root!`, `skip_if_seccomp!`): with the reaper task active,
  allocate a real cell, let/make the nested auraed exit, call
  `cell.free()` and assert `Ok` (cgroup deleted, state `Freed`), not
  `FailedToKillCellChildren`. If a full-cell test is too heavy for CI,
  minimum viable: a unit test that registers a forked child pid in the
  registry, lets it exit, runs `reap_all()`, and asserts
  `waitpid(pid, WNOHANG)` still returns the real status (i.e. the reaper
  skipped it) — plus the inverse for an unregistered pid (reaper consumed
  it → `ECHILD`). These two registry-level tests are cheap, deterministic,
  and unprivileged; implement them regardless.
- **Registry hygiene** — unit test that `ManagedPid` drop removes the
  entry (guards against pid-reuse poisoning of the reaper's skip logic).

**Commit:** `fix(init): reaper discriminates managed pids via waitid(WNOWAIT) peek + registry`
(plus a preceding small commit if `pid_registry.rs` is added separately:
`feat(auraed): managed-pid registry for reaper coordination`)

### Step 4 — Verify

1. `cargo test -p auraed` (unprivileged set) — all pre-existing tests
   pass, including `executables.rs` timing-sensitive ones and
   `mod.rs::init_should_call_matching_system_runtime` (which must remain
   mock-friendly — reaper install is outside `init_with_runtimes`).
2. Run root-gated tests where the environment allows
   (`test-all` path / `skip_if_not_root!` honored otherwise).
3. `make lint` (fmt + clippy) — the workspace pins clippy in CI; watch for
   `unsafe` block lints around `libc::_exit` (annotate with
   `// SAFETY:` comment per crate style).
4. Sanity-check `git log` messages and that nothing was pushed.

## Acceptance Criteria

- [x] F2 fixed: exec failure in the clone3 child calls `libc::_exit(127)`;
      no code path in the child branch can return into the parent's stack
- [x] F3 fixed: subreaper + reaper task installed for `Context::Container`
      via a shared `install_reaper(context)` in `init()`; per-runtime
      duplication in Pid1/Cell runtimes removed
- [x] F1 designed and implemented: managed-pid registry (`pid_registry.rs`)
      with RAII guards; executables and nested auraeds register at spawn
      and unregister after their owner consumes the status; `reap_all()`
      peeks with `waitid(Id::All, WEXITED|WNOHANG|WNOWAIT)` and consumes
      only unmanaged pids; head-of-line limitation documented in module docs
- [x] All existing tests still pass (`cargo test -p auraed --lib`: 86
      passed, 0 failed, stable across 3 runs; root-gated tests skip as
      designed in this unprivileged environment)
- [x] New regression test: executable self-exit returns its real status
      via `stop()` with the reaper task active (F1, Conflict 1) —
      `stop_after_natural_exit_with_reaper_sweep_returns_real_status`
      invokes `reap_all()` deterministically at the worst moment;
      verified to fail when the registry check is disabled
- [x] New regression tests: registered pid survives `reap_all()` for its
      owner to reap; unregistered pid is consumed (F1, registry level);
      cell `free()` succeeds with reaper active (F1 Conflict 2, root-gated)
- [x] New regression test: bogus auraed path leaves zero running processes
      carrying the cell's unique socket arg (F2, root-gated)
- [x] New regression tests: `needs_reaper` per context, and a zombie is
      reaped by the reaper path used by the container context (F3)
- [x] All fixes committed locally on `pid1` with clear, per-finding commit
      messages; nothing pushed to remote (5fc8ac3 F2, 34de1c1 F3,
      e627787 + 95e2af3 F1)

## Code Pointers

### Files to Modify

- `auraed/src/cells/cell_service/cells/nested_auraed/nested_auraed.rs`
  (lines 143–159): F2 — replace `return Err(e)` after failed `exec()` with
  `libc::_exit(127)`; F1 — wrap `clone.call()` in
  `pid_registry::register_spawn`, add `ManagedPid` guard field, drop guard
  after terminal status in `wait()` (lines 196–205)
- `auraed/src/init/mod.rs` (lines 79–100, 127–150): F3 — add
  `Context::needs_reaper`, `install_reaper(context)`, call from `init()`
  after runtime dispatch; add unit tests
- `auraed/src/init/system_runtimes/pid1_system_runtime.rs` (lines 73–81):
  F3 — remove per-runtime reaper install (and unused imports)
- `auraed/src/init/system_runtimes/cell_system_runtime.rs` (lines 41–49):
  F3 — remove per-runtime reaper install (and unused imports)
- `auraed/src/init/sigchld_reaper.rs` (lines 16–36, 73–94): F1 — rework
  `reap_all()` to `waitid(WNOWAIT)` peek + registry check + targeted
  consume; retry on `EINTR` (also resolves an F12 nit); update module docs
- `auraed/src/cells/cell_service/executables/executable.rs` (lines 93–94,
  149–175): F1 — register spawn in `start()`, store guard, drop guard
  after `child.wait().await` in `kill()`
- `auraed/src/lib.rs`: F1 — declare `pub(crate) mod pid_registry;`
- `auraed/src/cells/cell_service/executables/executables.rs` (tests): F1 —
  reaper-active self-exit regression test (or place under `auraed/tests/`)

### Files to Create

- `auraed/src/pid_registry.rs`: managed-pid registry — global
  `LazyLock<Mutex<HashSet<i32>>>`, `ManagedPid` RAII guard,
  `register_spawn` (lock-across-spawn to close the exit-before-register
  race), `lock()` accessor for the reaper sweep; unit tests for guard
  drop and skip/consume behavior

### Files NOT Changed (consulted)

- `auraed/src/cells/cell_service/cells/cell.rs` — `do_free!` early-return
  behavior becomes correct once F1 removes the spurious `ECHILD`; no edit
  needed
- `auraed/src/init/system_runtimes/container_system_runtime.rs` — covered
  by the hoisted `install_reaper`; no per-runtime code added
- `auraed/src/graceful_shutdown.rs` — final `reap_all()` sweep at line 140
  inherits the discriminating behavior automatically

## Notes

- **Assumption:** "issue number" was not provided in the context; the plan
  references the review doc `docs/reviews/pid1-review.md` (commit
  `2a5ba9d`) as the source of record.
- **Design choice (F1):** option (a) — WNOWAIT peek + registry — over
  option (b) — centralized reaping with pid→channel status distribution.
  (b) is architecturally cleaner (systemd's model) but requires displacing
  tokio's internal child reaping; too invasive for a blocking-bug fix.
  Documented in `sigchld_reaper.rs` module docs as future direction,
  together with the pidfd-based async wait (`nested_auraed.rs:40-41`)
  that the F6/F7 fast-follow should use.
- **Accepted limitation (F1):** a managed zombie at the head of the
  kernel's wait queue pauses orphan reaping until its owner consumes it.
  Owners reap promptly in all flows except "nested auraed dies with no
  free() call", which was equally unreaped before this branch — no
  regression, explicitly documented.
- **Race note (F1):** registration must be atomic with spawn (child could
  exit before the parent registers it). Solved by holding the registry
  mutex across spawn (`register_spawn`); the reaper sweep takes the same
  mutex. Unregistration must be immediate after status consumption to
  avoid pid-reuse poisoning the skip set.
- **Test-harness constraints:** `spawn_reaper_task` must be installed at
  most once per process → reaper-active tests live in their own
  integration-test binary; root/seccomp-gated tests use the existing
  `skip_if_not_root!` / `skip_if_seccomp!` macros; `AURAED_RUNTIME` is a
  process-wide `OnceLock`, so the F2 bogus-path test must not fight other
  tests over it (resolve at implementation time; fall back to `#[ignore]`
  + `test-all`).
- **Order of work:** F2 → F3 → F1, one commit each (F1 possibly two:
  registry, then reaper rework), so each lands independently reviewable
  and bisectable.
- Per instructions: local commits only on `pid1`; no push, no other git
  state changes during this planning phase (none were made).
- `AGENTS.md` referenced by the kickstart template does not exist in this
  repo; conventions taken from `Makefile` (`make lint`, `make test`) and
  existing code style instead.
