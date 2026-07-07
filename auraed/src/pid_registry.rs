/* -------------------------------------------------------------------------- *\
 *                |   █████╗ ██╗   ██╗██████╗  █████╗ ███████╗ |              *
 *                |  ██╔══██╗██║   ██║██╔══██╗██╔══██╗██╔════╝ |              *
 *                |  ███████║██║   ██║██████╔╝███████║█████╗   |              *
 *                |  ██╔══██║██║   ██║██╔══██╗██╔══██║██╔══╝   |              *
 *                |  ██║  ██║╚██████╔╝██║  ██║██║  ██║███████╗ |              *
 *                |  ╚═╝  ╚═╝ ╚═════╝ ╚═╝  ╚═╝╚═╝  ╚═╝╚══════╝ |              *
 *                +--------------------------------------------+              *
 *                                                                            *
 *                         Distributed Systems Runtime                        *
 * -------------------------------------------------------------------------- *
 * Copyright 2022 - 2024, the aurae contributors                              *
 * SPDX-License-Identifier: Apache-2.0                                        *
\* -------------------------------------------------------------------------- */

//! Registry of child pids owned by an in-process supervisor.
//!
//! Pids in this registry belong to children whose exit status some part
//! of auraed waits on explicitly: tokio-managed cell executables
//! (`Executable::kill` → `child.wait()`) and nested auraeds
//! (`NestedAuraed::wait` → `waitpid(pid, …)`). The global SIGCHLD reaper
//! (`init::sigchld_reaper`) must not consume their exit statuses — it
//! peeks with `waitid(…, WNOWAIT)` and skips any pid found here.
//!
//! Two rules keep the registry sound against pid reuse and exit races:
//!
//! * Registration is atomic with spawn: [register_spawn] holds the
//!   registry lock across the spawn syscall, and the reaper's sweep takes
//!   the same lock, so a child that exits immediately (SIGCHLD → sweep)
//!   can never be observed as unmanaged before its pid is registered.
//! * Unregistration is immediate after the owner consumes the status
//!   (drop the [ManagedPid] guard): once reaped, the kernel may recycle
//!   the pid, and a stale entry would make the reaper skip an unrelated
//!   future orphan that got the same pid.

use nix::unistd::Pid;
use std::collections::HashSet;
use std::sync::{LazyLock, Mutex, MutexGuard};

static MANAGED_PIDS: LazyLock<Mutex<HashSet<i32>>> =
    LazyLock::new(|| Mutex::new(HashSet::new()));

fn registry() -> MutexGuard<'static, HashSet<i32>> {
    // The set is only mutated by infallible insert/remove, so a poisoned
    // lock still holds consistent data; recover rather than cascade the
    // panic (ManagedPid::drop must never panic).
    MANAGED_PIDS.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// RAII guard for a registered pid: unregisters it on drop.
///
/// Drop this as soon as the owner has consumed the child's exit status
/// (or learned via `ECHILD` that the pid is no longer its child) — see
/// the pid-reuse rule in the module docs.
#[derive(Debug)]
pub(crate) struct ManagedPid(i32);

impl Drop for ManagedPid {
    fn drop(&mut self) {
        let _ = registry().remove(&self.0);
    }
}

/// Run `spawn` while holding the registry lock and register the pid
/// `pid_of` extracts from the result before releasing. Returns the spawn
/// result together with the guard keeping the pid registered (`None` if
/// `pid_of` produced no pid).
pub(crate) fn register_spawn<T, E>(
    spawn: impl FnOnce() -> Result<T, E>,
    pid_of: impl FnOnce(&T) -> Option<Pid>,
) -> Result<(T, Option<ManagedPid>), E> {
    let mut managed = registry();
    let spawned = spawn()?;
    let guard = pid_of(&spawned).map(|pid| {
        let _ = managed.insert(pid.as_raw());
        ManagedPid(pid.as_raw())
    });
    Ok((spawned, guard))
}

/// Lock the registry for the reaper's sweep. Takes the same lock as
/// [register_spawn]; hold it only for `WNOHANG` (non-blocking) wait
/// calls and set lookups — never across an await point.
pub(crate) fn lock() -> MutexGuard<'static, HashSet<i32>> {
    registry()
}

#[cfg(test)]
mod tests {
    use super::*;

    // Fake pids are negative so they can never collide with a real child
    // of the test process, and unique per test because the registry is
    // process-global.

    #[test]
    fn register_spawn_registers_pid_and_guard_drop_unregisters() {
        let fake_pid = -41001;
        let (spawned, guard) = register_spawn::<_, std::convert::Infallible>(
            || Ok(fake_pid),
            |pid| Some(Pid::from_raw(*pid)),
        )
        .expect("infallible spawn");
        assert_eq!(spawned, fake_pid);
        assert!(
            lock().contains(&fake_pid),
            "pid must be registered while the guard is alive"
        );

        drop(guard);
        assert!(
            !lock().contains(&fake_pid),
            "guard drop must unregister the pid (stale entries would make \
             the reaper skip a recycled pid)"
        );
    }

    #[test]
    fn register_spawn_without_pid_registers_nothing() {
        let fake_pid = -41002;
        let (_, guard) = register_spawn::<_, std::convert::Infallible>(
            || Ok(fake_pid),
            |_| None,
        )
        .expect("infallible spawn");
        assert!(guard.is_none());
        assert!(!lock().contains(&fake_pid));
    }

    #[test]
    fn register_spawn_propagates_spawn_error() {
        let result = register_spawn(
            || Err::<i32, &str>("spawn failed"),
            |pid| Some(Pid::from_raw(*pid)),
        );
        assert_eq!(result.expect_err("spawn error"), "spawn failed");
    }
}
