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

use super::isolation_controls::{Isolation, IsolationControls};
use crate::AURAED_RUNTIME;
use crate::pid_registry::{self, ManagedPid};
use client::AuraeSocket;
use clone3::Flags;
use nix::{
    errno::Errno,
    libc::{self, SIGCHLD},
    sys::{
        signal::{Signal, Signal::SIGKILL, Signal::SIGTERM},
        wait::{WaitStatus, waitpid},
    },
    unistd::Pid,
};
use std::path::PathBuf;
use std::{
    io,
    os::unix::process::{CommandExt, ExitStatusExt},
    process::{Command, ExitStatus},
};
use tracing::{error, info, trace};

#[derive(Debug)]
pub struct NestedAuraed {
    process: procfs::process::Process,
    // Shields the nested auraed's exit status from the global SIGCHLD
    // reaper until wait() consumes it (or this struct is dropped).
    managed_pid: Option<ManagedPid>,
    #[allow(unused)]
    pidfd: i32,
    #[allow(unused)]
    iso_ctl: IsolationControls,
    pub client_socket: AuraeSocket,
}

impl NestedAuraed {
    pub fn new(name: String, iso_ctl: IsolationControls) -> io::Result<Self> {
        // Here we launch a nested auraed with the --nested flag
        // which is used our way of "hooking" into the newly created
        // aurae isolation zone.

        let auraed_runtime = AURAED_RUNTIME.get().expect("runtime");

        let socket_path = format!(
            "{}/aurae-{}.sock",
            auraed_runtime.runtime_dir.to_string_lossy(),
            uuid::Uuid::new_v4(),
        );

        let client_socket = AuraeSocket::Path(socket_path.clone().into());

        let auraed_path: PathBuf =
            auraed_runtime.auraed.clone().try_into().expect("path to auraed");
        let mut command = Command::new(auraed_path);

        let _ = command.args([
            "--socket",
            &socket_path,
            "--nested", // NOTE: for now, the nested flag only signals for the code in the init module to not trigger (i.e., don't run the pid 1 code, run the non pid 1 code)
            "--server-crt",
            &auraed_runtime.server_crt.to_string_lossy(),
            "--server-key",
            &auraed_runtime.server_key.to_string_lossy(),
            "--ca-crt",
            &auraed_runtime.ca_crt.to_string_lossy(),
            "--runtime-dir",
            &auraed_runtime.runtime_dir.to_string_lossy(),
            "--library-dir",
            &auraed_runtime.library_dir.to_string_lossy(),
        ]);

        // We have a concern that the "command" API make change/break in the future and this
        // test is intended to help safeguard against that!
        // We check that the command we kept has the expected number of args following the call
        // to command.args, whose return value we ignored above.
        assert_eq!(command.get_args().len(), 13);

        // *****************************************************************
        // ██████╗██╗      ██████╗ ███╗   ██╗███████╗██████╗
        // ██╔════╝██║     ██╔═══██╗████╗  ██║██╔════╝╚════██╗
        // ██║     ██║     ██║   ██║██╔██╗ ██║█████╗   █████╔╝
        // ██║     ██║     ██║   ██║██║╚██╗██║██╔══╝   ╚═══██╗
        // ╚██████╗███████╗╚██████╔╝██║ ╚████║███████╗██████╔╝
        // ╚═════╝╚══════╝ ╚═════╝ ╚═╝  ╚═══╝╚══════╝╚═════╝
        // Clone docs: https://man7.org/linux/man-pages/man2/clone.2.html
        // *****************************************************************

        // Prepare clone3 command to "execute" the nested auraed
        let mut clone = clone3::Clone3::default();

        // [ Options ]

        // If the child fails to start, indicate an error
        // Set the pid file descriptor to -1
        let mut pidfd = -1;
        let _ = clone.flag_pidfd(&mut pidfd);

        // We have a concern that the "clone" API changes/breaks in the future and this
        // test is intended to help safeguard against that!
        // We check that the clone we kept has set the first flag we set above.
        assert_eq!(clone.as_clone_args().flags, Flags::PIDFD.bits());

        // Freeze the parent until the child calls execvp
        let _ = clone.flag_vfork();

        // Manage SIGCHLD for the nested process
        // Define SIGCHLD for signal handler
        let _ = clone.exit_signal(SIGCHLD as u64);

        // [ Namespaces and Isolation ]

        let mut isolation = Isolation::new(name);
        isolation.setup(&iso_ctl)?;

        // Always unshare the Cgroup namespace
        let _ = clone.flag_newcgroup();

        // Isolate Network
        if iso_ctl.isolate_network {
            let _ = clone.flag_newnet();
        }

        // Isolate Process
        if iso_ctl.isolate_process {
            let _ = clone.flag_newpid();
            let _ = clone.flag_newns();
            let _ = clone.flag_newipc();
            let _ = clone.flag_newuts();
        }

        // Execute the clone system call and create the new process with
        // the relevant namespaces. The pid is registered atomically with
        // the clone (the reaper's sweep takes the same lock), so the
        // global SIGCHLD reaper can never steal the exit status wait()
        // depends on — not even from a child that dies immediately.
        // CLONE_VFORK suspends us until the child execs or dies, so the
        // registry lock is held across exec latency — bounded, and the
        // cloned child never touches the lock.
        let child_iso_ctl = iso_ctl.clone();
        let (pid, managed_pid) = pid_registry::register_spawn(
            || match unsafe { clone.call() }? {
                0 => {
                    // child
                    let command = {
                        unsafe {
                            command.pre_exec(move || {
                                isolation.isolate_process(&child_iso_ctl)?;
                                isolation.isolate_network(&child_iso_ctl)?;
                                Ok(())
                            })
                        }
                    };

                    let e = command.exec();
                    // exec only returns on failure (including a failing
                    // pre_exec hook). We are the cloned child of a
                    // multithreaded daemon: unwinding into the parent's
                    // cloned stack would leave a duplicate auraed running
                    // (cloned gRPC listener, cloned runtime state). Report
                    // and die, never return.
                    //
                    // The error! is best-effort: allocating in the tracing
                    // path of a freshly cloned multithreaded process is not
                    // strictly async-signal-safe, but tini/dumb-init make
                    // the same diagnosability trade-off.
                    error!("exec of nested auraed failed: {e:#?}");
                    // SAFETY: _exit is async-signal-safe and terminates the
                    // child immediately. We deliberately avoid
                    // std::process::exit — atexit handlers and destructors
                    // belong to the parent's cloned state. 127 is the
                    // shell/init convention for exec failure.
                    unsafe { libc::_exit(127) }
                }
                pid => Ok::<_, io::Error>(pid),
            },
            |pid| Some(Pid::from_raw(*pid)),
        )?;

        // parent
        info!("Nested auraed running with host pid {}", pid.clone());
        let process =
            procfs::process::Process::new(pid).map_err(io::Error::other)?;

        Ok(Self { process, managed_pid, pidfd, iso_ctl, client_socket })
    }

    /// Sends a graceful shutdown signal to the nested process.
    pub fn shutdown(&mut self) -> io::Result<ExitStatus> {
        // TODO: Here, SIGTERM works when using auraescript, but hangs(?) during unit tests.
        //       SIGKILL, however, works. The hang is avoided if the process is not isolated.
        //       Tests have not been done to figure out which namespace is the cause of the hang.
        self.do_kill(Some(SIGTERM))?;
        self.wait()
    }

    /// Sends a [SIGKILL] signal to the nested process.
    pub fn kill(&mut self) -> io::Result<ExitStatus> {
        self.do_kill(Some(SIGKILL))?;
        self.wait()
    }

    fn do_kill<T: Into<Option<Signal>>>(
        &mut self,
        signal: T,
    ) -> io::Result<()> {
        let signal = signal.into();
        let pid = Pid::from_raw(self.process.pid);
        nix::sys::signal::kill(pid, signal)?;
        Ok(())
    }

    fn wait(&mut self) -> io::Result<ExitStatus> {
        let pid = Pid::from_raw(self.process.pid);

        let status = loop {
            match waitpid(pid, None) {
                Ok(status) => break status,
                Err(Errno::EINTR) => continue,
                Err(e) => {
                    if e == Errno::ECHILD {
                        // The status was consumed elsewhere; the pid is
                        // no longer ours to track — evict it so the
                        // reaper doesn't skip a recycled pid.
                        self.managed_pid = None;
                    }
                    return Err(e.into());
                }
            }
        };

        if matches!(status, WaitStatus::Exited(..) | WaitStatus::Signaled(..)) {
            // We consumed the terminal status: the kernel may recycle
            // the pid now, so it must leave the registry immediately.
            self.managed_pid = None;
        }

        let exit_status = match status {
            WaitStatus::Exited(_, code) => {
                trace!("Pid {pid} exited with code {code}");
                ExitStatus::from_raw(code << 8)
            }
            WaitStatus::Signaled(_, sig, core_dumped) => {
                if core_dumped {
                    error!("Pid {pid} killed by signal {sig} (core dumped)");
                } else {
                    trace!("Pid {pid} killed by signal {sig}");
                }
                ExitStatus::from_raw(sig as i32)
            }
            WaitStatus::Stopped(_, sig) => {
                error!("Pid {pid} unexpectedly stopped by signal {sig}");
                return Err(io::Error::other(format!(
                    "process {pid} stopped by signal {sig}"
                )));
            }
            WaitStatus::Continued(_) => {
                error!("Pid {pid} unexpectedly continued");
                return Err(io::Error::other(format!(
                    "process {pid} continued unexpectedly"
                )));
            }
            WaitStatus::PtraceEvent(_, sig, event) => {
                error!(
                    "Pid {pid} unexpected ptrace event {event} (signal {sig})"
                );
                return Err(io::Error::other(format!(
                    "unexpected ptrace event for process {pid}"
                )));
            }
            WaitStatus::PtraceSyscall(_) => {
                error!("Pid {pid} unexpected ptrace syscall-stop");
                return Err(io::Error::other(format!(
                    "unexpected ptrace syscall-stop for process {pid}"
                )));
            }
            WaitStatus::StillAlive => {
                error!("Pid {pid} still alive after waitpid");
                return Err(io::Error::other(format!(
                    "process {pid} still alive after waitpid"
                )));
            }
        };

        Ok(exit_status)
    }

    pub fn pid(&self) -> Pid {
        Pid::from_raw(self.process.pid)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AURAED_RUNTIME, AuraedPath, AuraedRuntime};
    use test_helpers::*;

    /// Marker env var used to run the body of
    /// [exec_failure_child_exits_127_and_leaves_no_duplicate] in a fresh
    /// process (see the comment in the test).
    const F2_HELPER_ENV: &str = "AURAE_TEST_F2_EXEC_FAILURE_HELPER";

    /// F2 regression: when the clone3 child fails to exec (bogus auraed
    /// path), it must `_exit(127)` instead of unwinding into the parent's
    /// cloned stack, which would leave a duplicate auraed running.
    #[test]
    fn exec_failure_child_exits_127_and_leaves_no_duplicate() {
        skip_if_not_root!(
            "exec_failure_child_exits_127_and_leaves_no_duplicate"
        );
        // Docker's seccomp security profile (https://docs.docker.com/engine/security/seccomp/) blocks clone
        skip_if_seccomp!(
            "exec_failure_child_exits_127_and_leaves_no_duplicate"
        );

        if std::env::var(F2_HELPER_ENV).is_ok() {
            exec_failure_helper_body();
            return;
        }

        // AURAED_RUNTIME is a process-wide OnceCell and this test needs a
        // bogus auraed path, which would poison the runtime for other
        // tests in this binary (e.g. cell.rs::test_cant_unfree). Re-run
        // just this test in a fresh process where setting the bogus
        // runtime is safe.
        let exe = std::env::current_exe().expect("current test binary");
        // module_path!() includes the crate name; libtest names do not.
        let test_name = format!(
            "{}::exec_failure_child_exits_127_and_leaves_no_duplicate",
            module_path!().split_once("::").expect("crate-prefixed path").1
        );
        // register_spawn (not a plain .status()) so the reaper task
        // another test may have installed in this binary cannot steal
        // the helper's exit status while it runs.
        let (mut helper, guard) = pid_registry::register_spawn(
            || {
                std::process::Command::new(exe)
                    .args(["--exact", &test_name, "--nocapture"])
                    .env(F2_HELPER_ENV, "1")
                    .spawn()
            },
            |child| Some(Pid::from_raw(child.id() as i32)),
        )
        .expect("spawn helper test process");
        let status = helper.wait().expect("wait for helper test process");
        drop(guard);
        assert!(
            status.success(),
            "helper test process reported failure: {status:?}"
        );
    }

    fn exec_failure_helper_body() {
        let bogus_auraed =
            format!("/nonexistent/auraed-{}", uuid::Uuid::new_v4());
        let runtime_dir = std::env::temp_dir()
            .join(format!("aurae-test-f2-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&runtime_dir).expect("create runtime dir");
        AURAED_RUNTIME
            .set(AuraedRuntime {
                auraed: AuraedPath::from_path(&bogus_auraed),
                runtime_dir: runtime_dir.clone(),
                ..Default::default()
            })
            .expect("AURAED_RUNTIME must be unset in the fresh helper process");

        // clone3 itself succeeds; only the child's exec fails. With
        // CLONE_VFORK we resume once the child execs or exits, so on
        // return the child has already died (or, pre-fix, unwound and
        // kept running as a duplicate — in which case new() in that
        // duplicate returns Err and this expect panics there).
        let mut nested = NestedAuraed::new(
            "f2-exec-failure".to_string(),
            IsolationControls::default(),
        )
        .expect("clone succeeds; only the child's exec fails");

        // The child must have _exit(127)ed; kill() on the zombie is a
        // no-op signal followed by the reap of the recorded status.
        let status = nested.kill().expect("reap the exec-failed child");
        assert_eq!(
            status.code(),
            Some(127),
            "exec failure must surface as _exit(127), got {status:?}"
        );

        // No running process may carry our unique socket path (a real
        // nested auraed would have it in argv; the exec-failed child is
        // gone).
        let marker = runtime_dir.to_string_lossy().to_string();
        let duplicates: Vec<String> = std::fs::read_dir("/proc")
            .expect("read /proc")
            .filter_map(|entry| {
                let entry = entry.ok()?;
                let pid: i32 = entry.file_name().to_str()?.parse().ok()?;
                let cmdline =
                    std::fs::read_to_string(format!("/proc/{pid}/cmdline"))
                        .ok()?;
                (cmdline.contains(&marker)).then(|| format!("{pid}: {cmdline}"))
            })
            .collect();
        assert!(
            duplicates.is_empty(),
            "no process may run with the cell's socket path after a failed \
             exec, found: {duplicates:?}"
        );

        let _ = std::fs::remove_dir_all(&runtime_dir);
    }
}
