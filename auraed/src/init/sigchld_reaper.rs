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
//!     drain zombies via `waitpid(-1, …, WNOHANG)`.
//!
//! The decision of *which* contexts install these lives in
//! `init::install_reaper`, keyed on `Context::needs_reaper` — one
//! decision point so a future context can't forget the reaper.
//!
//! Why tokio's signal stream and not signalfd: `#[tokio::main]` has
//! already spawned a multi-threaded runtime before `init()` runs, and
//! signalfd needs SIGCHLD blocked in every thread. tokio's
//! `signal(SignalKind::child())` installs a process-wide `sigaction`
//! handler (via signal_hook_registry) that writes to a self-pipe, so it
//! composes correctly with the existing runtime — no per-thread mask
//! gymnastics.

use nix::errno::Errno;
use nix::sys::prctl;
use nix::sys::wait::{WaitPidFlag, WaitStatus, waitpid};
use nix::unistd::Pid;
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

/// Drain every reapable child without blocking. Safe to call from any
/// thread; used both by the SIGCHLD task and as a final sweep during
/// graceful shutdown to catch zombies that landed after the last wake.
pub(crate) fn reap_all() {
    loop {
        match waitpid(Pid::from_raw(-1), Some(WaitPidFlag::WNOHANG)) {
            Ok(WaitStatus::Exited(pid, code)) => {
                info!("reaped pid {pid} (exit {code})");
            }
            Ok(WaitStatus::Signaled(pid, sig, core)) => {
                info!("reaped pid {pid} (signal {sig}, core: {core})");
            }
            Ok(WaitStatus::StillAlive) => return,
            // Stopped / Continued / PtraceEvent: not zombies, keep draining
            // in case something else is reapable behind them.
            Ok(_) => continue,
            // No children at all — nothing to do until the next SIGCHLD.
            Err(Errno::ECHILD) => return,
            Err(e) => {
                error!("waitpid in reaper failed: {e}");
                return;
            }
        }
    }
}
