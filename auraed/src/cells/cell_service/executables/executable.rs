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
use super::{ExecutableName, ExecutableSpec};
use crate::logging::log_channel::LogChannel;
use crate::pid_registry::{self, ManagedPid};
use nix::sys::signal::{Signal, killpg};
use nix::unistd::Pid;
use std::{
    ffi::OsString,
    io,
    process::{ExitStatus, Stdio},
};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::task::JoinHandle;
use tracing::info_span;

// TODO: decide if we're going to use the description or not.  Remove if not.
#[allow(dead_code)]
#[derive(Debug)]
pub struct Executable {
    pub name: ExecutableName,
    pub description: String,
    pub stdout: LogChannel,
    pub stderr: LogChannel,
    state: ExecutableState,
    // Captured at spawn so killpg targets the right group even after Tokio
    // internally reaps the leader (which clears `Child::id()`).
    pid: Option<Pid>,
    // Shields the child's exit status from the global SIGCHLD reaper
    // until it is consumed in kill() (or this executable is dropped).
    managed_pid: Option<ManagedPid>,
}

#[derive(Debug)]
enum ExecutableState {
    Init {
        command: Command,
    },
    Started {
        #[allow(unused)]
        program: OsString,
        #[allow(unused)]
        args: Vec<OsString>,
        child: Child,
        stdout: JoinHandle<()>,
        stderr: JoinHandle<()>,
    },
    Stopped(ExitStatus),
}

impl Executable {
    pub fn new<T: Into<ExecutableSpec>>(spec: T) -> Self {
        let ExecutableSpec { name, description, command } = spec.into();
        let state = ExecutableState::Init { command };
        let stdout = LogChannel::new(format!("{name}::stdout"));
        let stderr = LogChannel::new(format!("{name}::stderr"));
        Self {
            name,
            description,
            stdout,
            stderr,
            state,
            pid: None,
            managed_pid: None,
        }
    }

    /// Starts the underlying process.
    /// Does nothing if [Executable] has previously been started.
    pub fn start(
        &mut self,
        uid: Option<u32>,
        gid: Option<u32>,
    ) -> io::Result<()> {
        let ExecutableState::Init { command } = &mut self.state else {
            return Ok(());
        };

        let mut command = command
            .kill_on_drop(true)
            .current_dir("/")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0);

        if let Some(uid) = uid {
            command = command.uid(uid);
        }
        if let Some(gid) = gid {
            command = command.gid(gid);
        }
        // Register the pid atomically with spawn so the global reaper
        // cannot steal the exit status of a child that dies instantly
        // (tokio's child.wait() in kill() must observe the real status).
        let (mut child, managed_pid) = pid_registry::register_spawn(
            || command.spawn(),
            |child| child.id().map(|id| Pid::from_raw(id as i32)),
        )?;
        self.pid = child.id().map(|id| Pid::from_raw(id as i32));
        self.managed_pid = managed_pid;

        let log_channel = self.stdout.clone();
        let stdout = child.stdout.take().expect("stdout");
        let span = info_span!("running process", name = ?self.name);
        let stdout = tokio::spawn(async move {
            let log_channel = log_channel;
            let mut span = Some(span);
            let mut stdout = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = stdout.next_line().await {
                let entered_span = span.take().expect("span").entered();
                //info!(level = "info", channel = log_channel.name, line);
                // if std::env::var("AER").is_ok() {
                //     println!("{line}");
                // }
                log_channel.send(line);
                span = Some(entered_span.exit());
            }
        });

        let log_channel = self.stderr.clone();
        let stderr = child.stderr.take().expect("stderr");
        let span = info_span!("running process", name = ?self.name);
        let stderr = tokio::spawn(async move {
            let log_channel = log_channel;
            let mut span = Some(span);
            let mut stderr = BufReader::new(stderr).lines();
            while let Ok(Some(line)) = stderr.next_line().await {
                let entered_span = span.take().expect("span").entered();
                // info!(level = "error", channel = log_channel.name, line);
                // if std::env::var("AER").is_ok() {
                //     println!("{line}");
                // }
                log_channel.send(line);
                span = Some(entered_span.exit());
            }
        });

        self.state = ExecutableState::Started {
            program: command.as_std().get_program().to_os_string(),
            args: command
                .as_std()
                .get_args()
                .map(|arg| arg.to_os_string())
                .collect(),
            child,
            stdout,
            stderr,
        };

        Ok(())
    }

    /// Stops the executable and returns the [ExitStatus].
    /// If the executable has never been started, returns [None].
    pub async fn kill(&mut self) -> io::Result<Option<ExitStatus>> {
        // Pid is captured at spawn (Pid is Copy), so we can use it even
        // after Tokio internally reaps the leader.
        let captured_pid = self.pid;
        Ok(match &mut self.state {
            ExecutableState::Init { .. } => None,
            ExecutableState::Started { child, stdout, stderr, .. } => {
                // killpg the whole group (PGID == child PID via
                // process_group(0)); child.kill() would only signal the
                // leader and orphan grandchildren that joined the group.
                let killpg_result = killpg(
                    captured_pid.expect("started exe has captured pid"),
                    Signal::SIGKILL,
                )
                .map_err(io::Error::from);
                // Always reap and join the reader tasks, even if killpg
                // failed — otherwise the Child stays un-awaited and the
                // stdout/stderr handles leak until their pipes close.
                let wait_result = child.wait().await;
                // Status consumed (or ECHILD — no longer our child either
                // way): the kernel may recycle the pid now, so it must
                // leave the registry immediately. A stale entry would make
                // the reaper skip an unrelated future orphan that got the
                // same pid.
                self.managed_pid = None;
                let exit_status = wait_result?;
                let _ = tokio::join!(stdout, stderr);
                self.state = ExecutableState::Stopped(exit_status);
                killpg_result?;
                Some(exit_status)
            }
            ExecutableState::Stopped(status) => Some(*status),
        })
    }

    /// Returns the captured [Pid] for executables that have been started.
    /// Returns [None] before [Executable::start] has been called.
    pub fn pid(&self) -> Option<Pid> {
        self.pid
    }
}
