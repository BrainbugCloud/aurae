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

use super::{
    Executable, ExecutableName, ExecutableSpec, ExecutablesError, Result,
};
use nix::libc;
use nix::sys::signal::{Signal, killpg};
use std::{collections::HashMap, process::ExitStatus};
use tracing::warn;

type Cache = HashMap<ExecutableName, Executable>;

/// An in-memory store for the list of executables created with Aurae.
#[derive(Debug, Default)]
pub struct Executables {
    cache: Cache,
}

impl Executables {
    pub fn start<T: Into<ExecutableSpec>>(
        &mut self,
        executable_spec: T,
        uid: Option<u32>,
        gid: Option<u32>,
    ) -> Result<&Executable> {
        let executable_spec = executable_spec.into();

        // TODO: replace with try_insert when it becomes stable
        // Check if there was already an executable with the same name.
        if self.cache.contains_key(&executable_spec.name) {
            return Err(ExecutablesError::ExecutableExists {
                executable_name: executable_spec.name,
            });
        }

        let executable_name = executable_spec.name.clone();
        let mut executable = Executable::new(executable_spec);

        // start the exe before we add it to the cache, as otherwise a failure leads to the
        // executable remaining in the cache and start cannot be called again.
        executable.start(uid, gid).map_err(|e| {
            ExecutablesError::FailedToStartExecutable {
                executable_name: executable_name.clone(),
                source: e,
            }
        })?;

        // `or_insert` will always insert as we've already assured ourselves that the key does not
        // exist.
        let inserted_executable =
            self.cache.entry(executable_name).or_insert_with(|| executable);

        Ok(inserted_executable)
    }

    pub fn get(&self, executable_name: &ExecutableName) -> Result<&Executable> {
        let Some(executable) = self.cache.get(executable_name) else {
            return Err(ExecutablesError::ExecutableNotFound {
                executable_name: executable_name.clone(),
            });
        };
        Ok(executable)
    }

    pub async fn stop(
        &mut self,
        executable_name: &ExecutableName,
    ) -> Result<ExitStatus> {
        let Some(executable) = self.cache.get_mut(executable_name) else {
            return Err(ExecutablesError::ExecutableNotFound {
                executable_name: executable_name.clone(),
            });
        };

        match executable.kill().await {
            Ok(Some(status)) => {
                let _ = self.cache.remove(executable_name);
                Ok(status)
            }
            Ok(None) => {
                // Cache invariant: only started executables are inserted
                // into the cache (see `start` above), so kill() on a cached
                // entry cannot return Ok(None).
                unreachable!(
                    "executable {executable_name:?} is in cache without \
                     having been started"
                );
            }
            Err(e)
                if matches!(
                    e.raw_os_error(),
                    Some(libc::ESRCH) | Some(libc::ECHILD)
                ) =>
            {
                // killpg ESRCH (group already empty) or wait ECHILD (kernel
                // already reaped). Process is gone; evict and report
                // distinctly so callers can render stop idempotent without
                // collapsing this with "name not in cache".
                warn!(
                    "executable {executable_name:?} already exited before \
                     stop: {e}"
                );
                let _ = self.cache.remove(executable_name);
                Err(ExecutablesError::ExecutableAlreadyExited {
                    executable_name: executable_name.clone(),
                })
            }
            Err(e) => Err(ExecutablesError::FailedToStopExecutable {
                executable_name: executable_name.clone(),
                source: e,
            }),
        }
    }

    /// Send `signal` to the process group of every running executable.
    /// Best-effort fan-out; per-executable errors are logged, not returned.
    pub fn signal_all(&self, signal: Signal) {
        for exe in self.cache.values() {
            if let Some(pid) = exe.pid()
                && let Err(e) = killpg(pid, signal)
            {
                warn!(
                    "signal_all: killpg({pid}, {signal:?}) for {:?} failed: {e}",
                    exe.name
                );
            }
        }
    }

    /// Stops all executables concurrently
    pub async fn broadcast_stop(&mut self) {
        let mut names = vec![];
        for exe in self.cache.values_mut() {
            if let Err(e) = exe.kill().await {
                warn!("broadcast_stop: failed to kill {:?}: {e}", exe.name);
            }
            names.push(exe.name.clone())
        }

        for name in names {
            let _ = self.cache.remove(&name);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::process::ExitStatusExt;
    use tokio::process::Command;

    fn spec_for(name: &ExecutableName) -> ExecutableSpec {
        spec_with_command(name, "sleep 60")
    }

    fn spec_with_command(
        name: &ExecutableName,
        sh_arg: &str,
    ) -> ExecutableSpec {
        let mut command = Command::new("sh");
        let _ = command.arg("-c");
        let _ = command.arg(sh_arg);
        ExecutableSpec {
            name: name.clone(),
            description: format!("test executable {name}"),
            command,
        }
    }

    #[tokio::test]
    async fn start_should_cache_pid_and_reject_duplicates() {
        let mut executables = Executables::default();
        let exe_name = ExecutableName::new(format!(
            "unit-test-exe-{}",
            uuid::Uuid::new_v4()
        ));

        let executable = executables
            .start(spec_for(&exe_name), None, None)
            .expect("start executable");
        assert!(
            executable.pid().is_some(),
            "expected spawned process to expose a pid"
        );

        let err = executables
            .start(spec_for(&exe_name), None, None)
            .expect_err("duplicate start should fail");
        assert!(
            matches!(err, ExecutablesError::ExecutableExists { .. }),
            "expected ExecutableExists error, got {err:?}"
        );

        let status =
            executables.stop(&exe_name).await.expect("stop executable");
        assert!(
            status.success() || status.signal() == Some(9),
            "expected graceful stop or SIGKILL, got status {status:?}"
        );
    }

    /// Stopping a short-lived executable that has already finished running
    /// must still return Ok (the cache holds the Stopped state) and must
    /// evict the cache entry.
    #[tokio::test]
    async fn stop_after_natural_exit_returns_ok_and_evicts() {
        let mut executables = Executables::default();
        let exe_name = ExecutableName::new(format!(
            "unit-test-self-exit-{}",
            uuid::Uuid::new_v4()
        ));

        let pid = executables
            .start(spec_with_command(&exe_name, "true"), None, None)
            .expect("start executable")
            .pid()
            .expect("captured pid")
            .as_raw();

        // Give the leader time to exit. It will sit as a zombie until
        // child.wait() is called inside stop(); we just need to ensure the
        // process has actually finished its work before we test stop().
        let deadline =
            std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::fs::metadata(format!("/proc/{pid}/cmdline"))
            .map(|_| true)
            .unwrap_or(false)
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }

        let _ = executables
            .stop(&exe_name)
            .await
            .expect("stop after natural exit should be Ok");

        // Cache must have been evicted, so a second stop reports
        // ExecutableNotFound (the cache-miss variant), distinct from
        // ExecutableAlreadyExited.
        let err = executables
            .stop(&exe_name)
            .await
            .expect_err("second stop should report ExecutableNotFound");
        assert!(
            matches!(err, ExecutablesError::ExecutableNotFound { .. }),
            "expected ExecutableNotFound after eviction, got {err:?}"
        );
    }

    /// `signal_all` must deliver the chosen signal to each running
    /// executable's process group. With no trap installed in the child,
    /// SIGTERM's default disposition (terminate) takes effect; we poll
    /// /proc/<pid>/status for State:Z to confirm termination and then
    /// reap via stop(), accepting either Signaled(SIGTERM) or the
    /// ExecutableAlreadyExited cleanup path depending on timing.
    #[tokio::test]
    async fn signal_all_forwards_to_each_executable_pgroup() {
        let mut executables = Executables::default();
        let exe_name = ExecutableName::new(format!(
            "unit-test-signal-all-{}",
            uuid::Uuid::new_v4()
        ));

        let pid = executables
            .start(spec_with_command(&exe_name, "exec sleep 60"), None, None)
            .expect("start executable")
            .pid()
            .expect("captured pid")
            .as_raw();

        executables.signal_all(Signal::SIGTERM);

        // Wait for the leader to actually exit. We can't rely on /proc/<pid>
        // disappearing because tokio still holds a Child handle and Linux
        // keeps the pid until reaped. Instead poll /proc/<pid>/status for
        // State: Z (zombie) — the kernel sets that as soon as the process
        // terminates, before reap.
        let deadline =
            std::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut exited = false;
        while std::time::Instant::now() < deadline {
            if let Ok(status) =
                std::fs::read_to_string(format!("/proc/{pid}/status"))
            {
                if status
                    .lines()
                    .any(|l| l.starts_with("State:") && l.contains('Z'))
                {
                    exited = true;
                    break;
                }
            } else {
                // /proc entry gone — also acceptable (already reaped)
                exited = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(
            exited,
            "expected pid {pid} to exit after SIGTERM via signal_all"
        );

        // Cleanup: stop() reaps and evicts. The leader is already gone, so
        // either Ok(Signaled(SIGTERM)) (raced ahead of the cache eviction)
        // or ExecutableAlreadyExited is acceptable.
        match executables.stop(&exe_name).await {
            Ok(status) => assert_eq!(
                status.signal(),
                Some(libc::SIGTERM),
                "expected SIGTERM exit, got {status:?}"
            ),
            Err(ExecutablesError::ExecutableAlreadyExited { .. }) => {}
            Err(e) => panic!("unexpected stop error: {e:?}"),
        }
    }

    /// F1 regression (review Conflict 1): with the global reaper
    /// sweeping — as it does in the Pid1/Cell/Container contexts — a
    /// self-exited executable's real exit status must still come back
    /// from stop(). Before the pid registry, reap_all() consumed the
    /// zombie first and stop() degraded to ExecutableAlreadyExited via
    /// ECHILD. reap_all() is invoked directly at the worst moment (the
    /// child is a zombie, not yet waited on) to make the race
    /// deterministic.
    #[tokio::test]
    async fn stop_after_natural_exit_with_reaper_sweep_returns_real_status() {
        let mut executables = Executables::default();
        let exe_name = ExecutableName::new(format!(
            "unit-test-reaper-race-{}",
            uuid::Uuid::new_v4()
        ));

        let pid = executables
            .start(spec_with_command(&exe_name, "true"), None, None)
            .expect("start executable")
            .pid()
            .expect("captured pid")
            .as_raw();

        // Wait for the leader to become a zombie (State: Z) — its status
        // is now up for grabs between reap_all and stop().
        let deadline =
            std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let Ok(status) =
                std::fs::read_to_string(format!("/proc/{pid}/status"))
            else {
                panic!(
                    "/proc/{pid} vanished: zombie was reaped by someone \
                     other than its owner"
                );
            };
            if status
                .lines()
                .any(|l| l.starts_with("State:") && l.contains('Z'))
            {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "pid {pid} did not exit within 5s"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }

        // Simulate the SIGCHLD reaper waking now: it must skip this
        // registered pid.
        crate::init::sigchld_reaper::reap_all();

        let status = executables.stop(&exe_name).await.expect(
            "stop must return the real exit status, not \
                     ExecutableAlreadyExited: the reaper must not have \
                     consumed it",
        );
        assert!(
            status.success(),
            "expected the real exit status of `true`, got {status:?}"
        );
    }

    /// Stopping a name that was never inserted must return ExecutableNotFound,
    /// not the already-exited variant.
    #[tokio::test]
    async fn stop_unknown_name_returns_not_found() {
        let mut executables = Executables::default();
        let exe_name = ExecutableName::new("never-started".to_string());

        let err = executables
            .stop(&exe_name)
            .await
            .expect_err("stop on unknown name should fail");
        assert!(
            matches!(err, ExecutablesError::ExecutableNotFound { .. }),
            "expected ExecutableNotFound, got {err:?}"
        );
    }
}
