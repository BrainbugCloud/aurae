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

//! PID 1 zombie reaping.
//!
//! When auraed runs as the init process of a PID namespace (true PID 1
//! or the leader of a nested cell), orphaned descendants are reparented
//! to it. Without an explicit waitpid loop those children remain as
//! zombies forever, eventually exhausting the namespace pid table.
//!
//! This module wires up two pieces:
//!   * `set_child_subreaper()` so reparented orphans land on us in
//!     contexts where we are not literally pid 1 (e.g. nested cells in
//!     newer kernels);
//!   * `spawn_reaper_task()` which uses tokio's async SIGCHLD stream to
//!     drain zombies on every wake via [reap_all].
//!
//! The decision of *which* contexts install these lives in
//! `init::install_reaper`, keyed on `Context::needs_reaper` — one
//! decision point so a future context can't forget the reaper.
//!
//! ## Coexisting with in-process supervisors
//!
//! Not every child is an orphan: cell executables are waited on by
//! tokio (`child.wait()`), and nested auraeds by `NestedAuraed::wait`
//! (`waitpid(pid, …)`). A blind `waitpid(-1, …)` sweep would race those
//! owners and steal their exit statuses — the owner then sees `ECHILD`,
//! which loses real exit codes and (worse) made `Cell::free`/`Cell::kill`
//! bail out before deleting the cgroup. So [reap_all] *peeks* with
//! `waitid(P_ALL, WEXITED | WNOHANG | WNOWAIT)` — which reports a zombie
//! without consuming it — and checks the pid against
//! [crate::pid_registry]: managed pids are left for their owners; only
//! unmanaged orphans are consumed, with a targeted `waitpid(pid, …)`.
//! The registry lock is held across the whole (non-blocking) sweep so a
//! concurrent `register_spawn` cannot be misjudged.
//!
//! Known head-of-line limitation: `waitid(P_ALL)` keeps reporting the
//! same zombie until it is consumed, so a *managed* zombie at the head
//! of the wait queue ends the sweep — orphans behind it wait until the
//! owner reaps (owners reap promptly in all flows except a nested auraed
//! that dies with no `free()` call, which lingered exactly the same way
//! before the reaper existed). The long-term fix is to monitor the
//! already-captured pidfd of each nested auraed (`waitid(P_PIDFD, …)` +
//! `AsyncFd`) so owners always reap promptly — or, further out, to
//! centralize *all* reaping here and distribute statuses to owners via a
//! pid→channel map (the systemd model), which would displace tokio's
//! internal child reaping.
//!
//! `graceful_shutdown`'s final `reap_all()` sweep inherits the same
//! discriminating logic: it can no longer steal a status the shutdown
//! path still wants to collect.
//!
//! Why tokio's signal stream and not signalfd: `#[tokio::main]` has
//! already spawned a multi-threaded runtime before `init()` runs, and
//! signalfd needs SIGCHLD blocked in every thread. tokio's
//! `signal(SignalKind::child())` installs a process-wide `sigaction`
//! handler (via signal_hook_registry) that writes to a self-pipe, so it
//! composes correctly with the existing runtime — no per-thread mask
//! gymnastics.

use crate::pid_registry;
use nix::errno::Errno;
use nix::sys::prctl;
use nix::sys::wait::{Id, WaitPidFlag, WaitStatus, waitid, waitpid};
use tokio::signal::unix::{SignalKind, signal};
use tracing::{error, info, warn};

pub fn set_child_subreaper() -> Result<(), nix::Error> {
    prctl::set_child_subreaper(true)
}

/// Install a long-lived tokio task that drains zombies on every SIGCHLD.
/// The handler is process-wide, so calling this more than once will
/// produce two tasks racing on `waitpid(-1, …)` — call exactly once per
/// process.
pub fn spawn_reaper_task() -> std::io::Result<()> {
    let mut sigchld = signal(SignalKind::child())?;
    // Fire-and-forget: the handle lives for the process. Joining would
    // serialize shutdown unnecessarily — the task exits on its own when
    // the runtime drops.
    let _handle = tokio::spawn(async move {
        loop {
            if sigchld.recv().await.is_none() {
                warn!("SIGCHLD stream closed; reaper task exiting");
                break;
            }
            reap_all();
        }
    });
    Ok(())
}

/// Drain every reapable *unmanaged* child without blocking; children
/// registered in [crate::pid_registry] are left for their in-process
/// owners (see the module docs). Safe to call from any thread; used both
/// by the SIGCHLD task and as a final sweep during graceful shutdown to
/// catch zombies that landed after the last wake.
pub(crate) fn reap_all() {
    // Hold the registry lock for the whole sweep: register_spawn takes
    // the same lock, so a child that exits right after spawn cannot be
    // observed here before its pid lands in the registry. Cheap — every
    // wait below is WNOHANG.
    let managed = pid_registry::lock();
    loop {
        // Peek without consuming: WNOWAIT leaves the zombie in place so
        // its owner can still collect the real status.
        match waitid(
            Id::All,
            WaitPidFlag::WEXITED | WaitPidFlag::WNOHANG | WaitPidFlag::WNOWAIT,
        ) {
            Ok(WaitStatus::StillAlive) => return,
            Ok(status) => {
                let Some(pid) = status.pid() else {
                    // Every non-StillAlive status carries a pid; defensive.
                    return;
                };
                if managed.contains(&pid.as_raw()) {
                    // Owned by a supervisor (tokio's child.wait or
                    // NestedAuraed::wait): leave the status for it.
                    // waitid(P_ALL) would keep returning this same
                    // zombie, so end the sweep — the owner's reap fires
                    // no new SIGCHLD, but any new zombie does,
                    // restarting us (head-of-line note in module docs).
                    return;
                }
                // Unmanaged orphan: consume it — targeted, never -1.
                match waitpid(pid, Some(WaitPidFlag::WNOHANG)) {
                    Ok(WaitStatus::Exited(pid, code)) => {
                        info!("reaped pid {pid} (exit {code})");
                    }
                    Ok(WaitStatus::Signaled(pid, sig, core)) => {
                        info!("reaped pid {pid} (signal {sig}, core: {core})");
                    }
                    // Someone else won a legal race for this pid
                    // (shouldn't happen for unmanaged pids, but
                    // harmless): keep sweeping.
                    Err(Errno::ECHILD) | Ok(_) => {}
                    Err(Errno::EINTR) => continue,
                    Err(e) => {
                        error!("targeted reap of {pid} failed: {e}");
                        return;
                    }
                }
            }
            // No children at all — nothing to do until the next SIGCHLD.
            Err(Errno::ECHILD) => return,
            Err(Errno::EINTR) => continue,
            Err(e) => {
                error!("waitid peek in reaper failed: {e}");
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pid_registry;
    use nix::unistd::Pid;
    use std::process::Command;
    use std::time::{Duration, Instant};

    /// Spawn a short-lived child via std (which never auto-reaps, unlike
    /// tokio) and block until the kernel marks it a zombie, so each test
    /// starts from a deterministic "unreaped status is available" state.
    fn spawn_zombie() -> std::process::Child {
        let child = Command::new("true").spawn().expect("spawn `true`");
        wait_until_zombie(child.id() as i32);
        child
    }

    /// Block until `pid` is a zombie — or until /proc/<pid> is gone,
    /// which for an *unmanaged* pid means a concurrent sweep (e.g. the
    /// reaper-task test's task) already consumed it. Callers assert on
    /// the status itself, so returning early here cannot mask a bug.
    fn wait_until_zombie(pid: i32) {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat"))
            else {
                return;
            };
            // State is the first field after the parenthesized comm.
            let state = stat
                .rsplit_once(')')
                .map(|(_, rest)| rest.trim_start())
                .and_then(|rest| rest.chars().next());
            if state == Some('Z') {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "pid {pid} did not become a zombie within 5s (state {state:?})"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// F1 regression (registry level): a pid registered by an in-process
    /// supervisor must survive the sweep with its exit status intact for
    /// the owner to collect. Deterministic — reap_all can never consume
    /// a registered pid, whatever order the kernel reports zombies in.
    #[test]
    fn reap_all_skips_managed_zombie_leaving_status_for_owner() {
        let (child, guard) = pid_registry::register_spawn(
            || Command::new("true").spawn(),
            |child| Some(Pid::from_raw(child.id() as i32)),
        )
        .expect("spawn managed child");
        let pid = Pid::from_raw(child.id() as i32);
        wait_until_zombie(pid.as_raw());

        reap_all();
        reap_all();

        // The status must still be there for the owner (us).
        let status = waitpid(pid, Some(WaitPidFlag::WNOHANG))
            .expect("managed zombie's status must survive reap_all");
        assert_eq!(
            status,
            WaitStatus::Exited(pid, 0),
            "owner must observe the real exit status"
        );
        // Status consumed: unregister immediately (pid-reuse rule).
        drop(guard);
    }

    /// F1/F3 regression (registry level): an unmanaged orphan is
    /// consumed by the sweep. Retried in a loop because a concurrent
    /// test's *managed* zombie can transiently sit at the head of the
    /// wait queue and end a sweep early (the documented head-of-line
    /// case); its owner reaps within milliseconds.
    #[test]
    // Not wait()ing on the child is the point: the sweep must reap it.
    #[allow(clippy::zombie_processes)]
    fn reap_all_consumes_unmanaged_zombie() {
        let child = spawn_zombie();
        let pid = child.id() as i32;

        let deadline = Instant::now() + Duration::from_secs(5);
        // Probe via /proc, not waitpid: a waitpid probe would consume
        // the very status we're asserting reap_all consumes.
        while std::fs::metadata(format!("/proc/{pid}")).is_ok() {
            reap_all();
            assert!(
                Instant::now() < deadline,
                "reap_all did not consume unmanaged zombie {pid} within 5s"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        // /proc/<pid> is gone: the zombie was reaped, and only the
        // sweep could have done it (std::process never waits on drop).
    }

    /// F3 regression (signal path): the reaper task — the exact
    /// configuration every init-like context (including Container) now
    /// gets from init::install_reaper — must drain an unmanaged zombie
    /// on SIGCHLD without any explicit wait by us. This is the only
    /// spawn_reaper_task call in this test binary ("call exactly once
    /// per process").
    #[tokio::test]
    async fn reaper_task_reaps_unmanaged_zombie_on_sigchld() {
        spawn_reaper_task().expect("install reaper task");

        let child = Command::new("true").spawn().expect("spawn `true`");
        let pid = child.id() as i32;
        drop(child);

        let deadline = Instant::now() + Duration::from_secs(5);
        while std::fs::metadata(format!("/proc/{pid}")).is_ok() {
            assert!(
                Instant::now() < deadline,
                "reaper task did not reap zombie {pid} within 5s"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}
