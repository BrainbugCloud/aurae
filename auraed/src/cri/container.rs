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

//! Tenant containers: the kubelet-scheduled workloads running inside a pod
//! sandbox.
//!
//! A tenant container is a libcontainer (youki) init container whose OCI
//! spec joins the sandbox init container's network/IPC/UTS namespaces via
//! `/proc/<init pid>/ns/*` paths, with a rootfs unpacked from the CRI image
//! store. Its identity, kubelet config, and terminal state are persisted as
//! one JSON record per container under the sandbox's pod directory so
//! containers survive an auraed restart.

use super::error::{Result, RuntimeServiceError};
use super::image_store::{ImageExecConfig, ImageRecord, ImageStore};
use super::logs::LogSink;
use crate::pid_registry;
use chrono::Utc;
use libcontainer::container::builder::ContainerBuilder;
use libcontainer::container::{Container, ContainerStatus};
use libcontainer::error::LibcontainerError;
use libcontainer::syscall::syscall::SyscallType;
use nix::errno::Errno;
use nix::libc;
use nix::sys::signal::Signal;
use nix::sys::wait::{WaitStatus, waitpid};
use nix::unistd::Pid;
use oci_spec::OciSpecError;
use oci_spec::runtime::{
    Capability, LinuxBuilder, LinuxCpuBuilder, LinuxDeviceCgroupBuilder,
    LinuxMemoryBuilder, LinuxNamespace, LinuxNamespaceBuilder,
    LinuxNamespaceType, LinuxResourcesBuilder, Mount as OciMount, MountBuilder,
    ProcessBuilder, RootBuilder, Spec, SpecBuilder, UserBuilder,
};
use proto::cri::{
    Container as CriContainer, ContainerConfig, ContainerState,
    ContainerStatus as CriContainerStatus, MountPropagation, NamespaceMode,
    PodSandboxConfig,
};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tracing::warn;

/// Subdirectory of a sandbox's pod directory holding one persisted
/// [`TenantRecord`] per tenant container.
pub const CONTAINER_RECORDS_DIRNAME: &str = "containers";

/// Subdirectory of a sandbox's bundle directory holding one OCI bundle
/// (config.json + rootfs) per tenant container.
const TENANT_BUNDLES_DIRNAME: &str = "tenants";

/// The default capability set granted to unprivileged containers,
/// matching containerd's defaults.
const DEFAULT_CAPABILITIES: &[Capability] = &[
    Capability::Chown,
    Capability::DacOverride,
    Capability::Fsetid,
    Capability::Fowner,
    Capability::Mknod,
    Capability::NetRaw,
    Capability::Setgid,
    Capability::Setuid,
    Capability::Setfcap,
    Capability::Setpcap,
    Capability::NetBindService,
    Capability::SysChroot,
    Capability::Kill,
    Capability::AuditWrite,
];

/// Every capability oci-spec knows, for the CRI `ALL` keyword.
const ALL_CAPABILITIES: &[Capability] = &[
    Capability::AuditControl,
    Capability::AuditRead,
    Capability::AuditWrite,
    Capability::BlockSuspend,
    Capability::Bpf,
    Capability::CheckpointRestore,
    Capability::Chown,
    Capability::DacOverride,
    Capability::DacReadSearch,
    Capability::Fowner,
    Capability::Fsetid,
    Capability::IpcLock,
    Capability::IpcOwner,
    Capability::Kill,
    Capability::Lease,
    Capability::LinuxImmutable,
    Capability::MacAdmin,
    Capability::MacOverride,
    Capability::Mknod,
    Capability::NetAdmin,
    Capability::NetBindService,
    Capability::NetBroadcast,
    Capability::NetRaw,
    Capability::Perfmon,
    Capability::Setgid,
    Capability::Setfcap,
    Capability::Setpcap,
    Capability::Setuid,
    Capability::SysAdmin,
    Capability::SysBoot,
    Capability::SysChroot,
    Capability::SysModule,
    Capability::SysNice,
    Capability::SysPacct,
    Capability::SysPtrace,
    Capability::SysRawio,
    Capability::SysResource,
    Capability::SysTime,
    Capability::SysTtyConfig,
    Capability::Syslog,
    Capability::WakeAlarm,
];

/// The persisted identity and kubelet-provided configuration of a tenant
/// container. Everything the CRI status/list surface must echo back
/// verbatim lives here.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TenantSpec {
    /// Unique runtime id of the container (a generated uuid).
    pub id: String,
    /// Id of the sandbox this container is scheduled into.
    pub sandbox_id: String,
    /// The full `ContainerConfig` the kubelet passed to `CreateContainer`.
    pub config: ContainerConfig,
    /// Resolved image id (config digest) the rootfs was unpacked from.
    pub image_id: String,
    /// Creation timestamp in nanoseconds since the epoch.
    pub created_at: i64,
    /// The sandbox's `log_directory`; `ContainerStatus.log_path` must be
    /// the full path (`log_directory` joined with the container's
    /// `log_path`), which the kubelet and critest read directly.
    #[serde(default)]
    pub log_directory: String,
}

/// The mutable lifecycle state of a tenant container, updated by
/// `StartContainer` and the exit waiter.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TenantRuntimeState {
    /// Start timestamp in nanoseconds (0 = never started).
    pub started_at: i64,
    /// Exit timestamp in nanoseconds (0 = not exited).
    pub finished_at: i64,
    /// Exit code; meaningful only when `finished_at != 0`.
    pub exit_code: i32,
    /// CamelCase reason per the CRI contract: Completed, Error, OOMKilled,
    /// Unknown.
    pub reason: String,
    /// The container's cgroup v2 directory, captured at start so the exit
    /// waiter can distinguish an OOM kill from a plain SIGKILL after the
    /// process is gone.
    #[serde(default)]
    pub cgroup_dir: String,
}

/// On-disk form of a tenant container: spec + last observed state.
#[derive(Debug, Serialize, Deserialize)]
struct TenantRecord {
    spec: TenantSpec,
    state: TenantRuntimeState,
}

#[derive(Debug, Clone)]
pub struct TenantContainer {
    pub spec: TenantSpec,
    pub container: Container,
    /// Shared with the exit waiter task, which records the exit status the
    /// moment the container's init process is reaped.
    state: Arc<Mutex<TenantRuntimeState>>,
    /// CRI-format log writer; `None` when the kubelet configured no log
    /// path or after recovery (the log pump dies with the daemon).
    log: Option<LogSink>,
    /// False while the stdout/stderr pumps are still draining into the
    /// log file. The CRI state holds at RUNNING until this flips so a
    /// kubelet that reads the log the moment it sees EXITED never races
    /// the final flush (containerd gives the same guarantee).
    logs_flushed: Arc<AtomicBool>,
    /// Write end of the container's stdin pipe, when the kubelet requested
    /// `stdin` (needed for `Attach`). Behind a mutex so the single writer is
    /// shared and can be dropped (closing the container's stdin) on detach.
    stdin: Option<Arc<tokio::sync::Mutex<Option<tokio::net::unix::pipe::Sender>>>>,
    /// Broadcast of the container's raw stdout/stderr for `Attach` clients.
    /// The log pump doubles as the producer; late subscribers see output
    /// from the moment they attach.
    stdout_tap: tokio::sync::broadcast::Sender<Vec<u8>>,
    stderr_tap: tokio::sync::broadcast::Sender<Vec<u8>>,
    /// Flips to `true` once both stdio pumps hit EOF (the container's process
    /// closed its stdout/stderr), letting an `Attach` client close its
    /// streams. `Arc` so [`TenantContainer`] stays `Clone`.
    stdio_closed: Arc<tokio::sync::watch::Sender<bool>>,
}

/// Clonable handles an [`Attach`](super::streaming) session splices to: the
/// container's stdin writer and its stdout/stderr broadcasts.
pub(crate) struct AttachHandles {
    pub stdin:
        Option<Arc<tokio::sync::Mutex<Option<tokio::net::unix::pipe::Sender>>>>,
    pub stdout: tokio::sync::broadcast::Receiver<Vec<u8>>,
    pub stderr: tokio::sync::broadcast::Receiver<Vec<u8>>,
    pub closed: tokio::sync::watch::Receiver<bool>,
}

/// Everything [`TenantContainer::create`] needs from the surrounding
/// sandbox.
pub struct SandboxContext<'a> {
    pub sandbox_id: &'a str,
    pub init_pid: i32,
    pub sandbox_config: &'a PodSandboxConfig,
}

impl TenantContainer {
    /// Create (but do not start) a tenant container: unpack the image into
    /// a fresh OCI bundle, build the spec joining the sandbox namespaces,
    /// and spawn the paused init process. On error the caller cleans up
    /// with [`cleanup_tenant_dirs`].
    pub async fn create(
        sandbox: SandboxContext<'_>,
        config: ContainerConfig,
        image: &ImageRecord,
        images: &ImageStore,
    ) -> Result<TenantContainer> {
        let container_id = uuid::Uuid::new_v4().simple().to_string();
        let create_error =
            |error: String| RuntimeServiceError::ContainerError {
                container_id: container_id.clone(),
                operation: "create",
                error,
            };
        let runtime = crate::AURAED_RUNTIME.get().ok_or_else(|| {
            create_error("auraed runtime not initialized".to_string())
        })?;
        let pod_dir = runtime.pods_dir().join(sandbox.sandbox_id);
        let bundle = tenant_bundle_dir(
            &runtime.bundles_dir(),
            sandbox.sandbox_id,
            &container_id,
        );

        let rootfs = bundle.join("rootfs");
        images
            .unpack(image, &rootfs)
            .await
            .map_err(|e| create_error(e.to_string()))?;
        let exec_config = images
            .read_exec_config(image)
            .await
            .map_err(|e| create_error(e.to_string()))?;

        // The kubelet's pod-level DNS config applies to every container in
        // the sandbox, not just the sandbox init.
        if let Some(dns_config) = &sandbox.sandbox_config.dns_config {
            super::write_resolv_conf(&rootfs, dns_config)
                .map_err(|e| create_error(format!("writing resolv.conf: {e}")))?;
        }

        let TenantOciSpec {
            spec: oci_spec,
            nonrecursive_ro,
            bidirectional_mounts,
        } = build_tenant_spec(
            &sandbox,
            &config,
            &exec_config,
            image,
            &rootfs,
        )
        .map_err(|e| create_error(e.to_string()))?;
        let config_json = serde_json::to_vec_pretty(&oci_spec)
            .map_err(|e| create_error(e.to_string()))?;
        std::fs::write(bundle.join("config.json"), config_json)
            .map_err(|e| create_error(e.to_string()))?;

        // Bind each BIDIRECTIONAL (rshared) volume into the rootfs here, in
        // auraed's (the host) mount namespace and before youki clones the
        // container namespace. The source is first made a shared subtree so
        // the bind joins its peer group; youki then copies the mount
        // verbatim (CLONE_NEWNS preserves peer membership) and leaves it
        // alone — the volume is omitted from the OCI spec — so mount events
        // propagate in both directions.
        for (host_path, container_path) in &bidirectional_mounts {
            ensure_source_shared(host_path).map_err(create_error)?;
            bind_bidirectional_into_rootfs(&rootfs, host_path, container_path)
                .map_err(create_error)?;
        }

        // Container stdout/stderr always go to a pipe: either pumped into
        // the kubelet's log file in CRI format, or drained and discarded.
        let log = log_sink(&sandbox, &config)
            .await
            .map_err(|e| create_error(e.to_string()))?;
        let (mut stdout_pump, stdout_fd) =
            LogSink::stdio_pipe().map_err(|e| create_error(e.to_string()))?;
        let (mut stderr_pump, stderr_fd) =
            LogSink::stdio_pipe().map_err(|e| create_error(e.to_string()))?;

        // When the kubelet requested stdin (an interactive/attachable
        // container), keep the write end so `Attach` can feed it; the read
        // end becomes the container's stdin so a shell blocks awaiting input
        // instead of seeing immediate EOF.
        let (stdin_handle, stdin_read_fd) = if config.stdin {
            let (read_fd, write_fd) = nix::unistd::pipe()
                .map_err(|e| create_error(format!("stdin pipe: {e}")))?;
            let sender = tokio::net::unix::pipe::Sender::from_owned_fd(write_fd)
                .map_err(|e| create_error(format!("stdin sender: {e}")))?;
            (
                Some(Arc::new(tokio::sync::Mutex::new(Some(sender)))),
                Some(read_fd),
            )
        } else {
            (None, None)
        };

        // Taps for `Attach`: the stdio pumps forward raw bytes here so an
        // attached client sees output while the log file is still written.
        let (stdout_tap, _) = tokio::sync::broadcast::channel(1024);
        let (stderr_tap, _) = tokio::sync::broadcast::channel(1024);
        let (stdio_closed, _) = tokio::sync::watch::channel(false);
        let stdio_closed = Arc::new(stdio_closed);

        // A BIDIRECTIONAL (rshared) volume must stay a shared peer of its
        // host source inside the container for container→host propagation.
        // youki's default pivot_root path recursively slaves the new root
        // (MS_SLAVE|MS_REC), which would downgrade the peer mount to a
        // slave (host→container only). Its no-pivot path uses MS_MOVE +
        // chroot instead and leaves propagation untouched, so use it when
        // such a volume is present (and only then, keeping pivot_root's
        // stronger isolation for every other container).
        let no_pivot = !bidirectional_mounts.is_empty();

        // register_spawn keeps the global SIGCHLD reaper from consuming
        // the init process's exit status before the waiter can record it.
        let spawned = pid_registry::register_spawn(
            || {
                let mut builder = ContainerBuilder::new(
                    container_id.clone(),
                    SyscallType::default(),
                )
                .with_stdout(stdout_fd)
                .with_stderr(stderr_fd);
                if let Some(stdin_read_fd) = stdin_read_fd {
                    builder = builder.with_stdin(stdin_read_fd);
                }
                builder
                    .with_root_path(pod_dir.clone())?
                    .as_init(&bundle)
                    .with_systemd(false)
                    .with_no_pivot(no_pivot)
                    .build()
            },
            |container: &Container| container.pid(),
        );
        let (container, managed_pid) = match spawned {
            Ok(spawned) => spawned,
            Err(e) => {
                // The libcontainer init process reports failures through
                // its (our) tracing subscriber, whose output lands on the
                // container's redirected stdio — the only place the real
                // errno survives. Capture it into the error. youki's
                // `Display` collapses to a generic "failed syscall", so the
                // error's source chain (which carries the syscall name and
                // errno) is appended too.
                let captured =
                    capture_stdio(&mut stdout_pump, &mut stderr_pump).await;
                let mut message = format_error_chain(&e);
                if !captured.is_empty() {
                    message.push_str(": ");
                    message.push_str(&captured);
                }
                return Err(create_error(message));
            }
        };

        // Non-recursively readonly mounts cannot be expressed in the OCI
        // spec youki implements (rbind+ro is applied recursively), so the
        // affected mounts are created writable and remounted read-only,
        // top mount only, inside the created (not yet started) container.
        if !nonrecursive_ro.is_empty()
            && let Some(pid) = container.pid()
        {
            remount_readonly_nonrecursive(pid.as_raw(), &nonrecursive_ro)
                .map_err(create_error)?;
        }

        let logs_flushed = Arc::new(AtomicBool::new(log.is_none()));
        // Each stdio stream is teed: raw bytes fan out to the Attach tap and,
        // when a log path is configured, into the CRI log file. The watcher
        // gates both the log-flush flag (EXITED visibility) and the
        // stdio-closed signal (Attach completion) on both pumps finishing.
        let stdout_task = LogSink::pump_tap(
            stdout_pump,
            "stdout",
            log.clone(),
            stdout_tap.clone(),
        );
        let stderr_task = LogSink::pump_tap(
            stderr_pump,
            "stderr",
            log.clone(),
            stderr_tap.clone(),
        );
        {
            let flushed = logs_flushed.clone();
            let closed = stdio_closed.clone();
            let _watcher = tokio::spawn(async move {
                let _ = stdout_task.await;
                let _ = stderr_task.await;
                flushed.store(true, Ordering::Release);
                let _ = closed.send(true);
            });
        }

        let tenant = TenantContainer {
            spec: TenantSpec {
                id: container_id,
                sandbox_id: sandbox.sandbox_id.to_string(),
                config,
                image_id: image.id.clone(),
                created_at: Utc::now()
                    .timestamp_nanos_opt()
                    .unwrap_or_default(),
                log_directory: sandbox.sandbox_config.log_directory.clone(),
            },
            container,
            state: Arc::new(Mutex::new(TenantRuntimeState::default())),
            log,
            logs_flushed,
            stdin: stdin_handle,
            stdout_tap,
            stderr_tap,
            stdio_closed,
        };
        tenant.save(&pod_dir)?;

        if let (Some(pid), Some(managed_pid)) =
            (tenant.container.pid(), managed_pid)
        {
            spawn_exit_waiter(
                pid,
                managed_pid,
                tenant.state.clone(),
                tenant.spec.clone(),
                record_path(&pod_dir, &tenant.spec.id),
            );
        }
        Ok(tenant)
    }

    /// Reconstruct a tenant container from its persisted record and
    /// libcontainer state. The exit waiter is not respawned: after a
    /// daemon restart the container process is no longer our child, so
    /// exit codes of containers that die later are reported as Unknown.
    pub fn recover(pod_dir: &Path, record_file: &Path) -> Result<Self> {
        let recover_error =
            |error: String| RuntimeServiceError::ContainerError {
                container_id: record_file.display().to_string(),
                operation: "recover",
                error,
            };
        let contents = std::fs::read(record_file)
            .map_err(|e| recover_error(e.to_string()))?;
        let record: TenantRecord = serde_json::from_slice(&contents)
            .map_err(|e| recover_error(e.to_string()))?;
        let mut container = Container::load(pod_dir.join(&record.spec.id))
            .map_err(|e| recover_error(e.to_string()))?;
        if let Err(e) = container.refresh_status() {
            warn!(
                "failed to refresh status of recovered container '{}': {e}",
                record.spec.id
            );
        }
        // A recovered container has no live stdio (the pumps died with the
        // previous daemon), so Attach is unavailable until it is recreated:
        // empty taps, and stdio already reported closed.
        let (stdout_tap, _) = tokio::sync::broadcast::channel(1);
        let (stderr_tap, _) = tokio::sync::broadcast::channel(1);
        let (stdio_closed, _) = tokio::sync::watch::channel(true);
        Ok(TenantContainer {
            spec: record.spec,
            container,
            state: Arc::new(Mutex::new(record.state)),
            log: None,
            logs_flushed: Arc::new(AtomicBool::new(true)),
            stdin: None,
            stdout_tap,
            stderr_tap,
            stdio_closed: Arc::new(stdio_closed),
        })
    }

    pub fn id(&self) -> &str {
        &self.spec.id
    }

    /// Clonable handles for an `Attach` session: the container's stdin writer
    /// and fresh subscriptions to its stdout/stderr broadcasts.
    pub(crate) fn attach_handles(&self) -> AttachHandles {
        AttachHandles {
            stdin: self.stdin.clone(),
            stdout: self.stdout_tap.subscribe(),
            stderr: self.stderr_tap.subscribe(),
            closed: self.stdio_closed.subscribe(),
        }
    }

    /// Snapshot of the mutable lifecycle state.
    pub fn runtime_state(&self) -> TenantRuntimeState {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Re-read the libcontainer status from disk and reconcile it with the
    /// recorded exit state (a recovered container may have died while no
    /// waiter was watching it).
    pub fn refresh(&mut self) {
        if let Err(e) = self.container.refresh_status() {
            warn!(
                "failed to refresh status of container '{}': {e}",
                self.spec.id
            );
        }
        if self.container.status() == ContainerStatus::Stopped {
            let mut state =
                self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.started_at != 0 && state.finished_at == 0 {
                // Died unobserved (e.g. while auraed was down).
                state.finished_at =
                    Utc::now().timestamp_nanos_opt().unwrap_or_default();
                state.exit_code = 255;
                state.reason = "Unknown".to_string();
                drop(state);
                if let Some(runtime) = crate::AURAED_RUNTIME.get() {
                    let pod_dir =
                        runtime.pods_dir().join(&self.spec.sandbox_id);
                    if let Err(e) = self.save(&pod_dir) {
                        warn!("failed to persist container state: {e}");
                    }
                }
            }
        }
    }

    /// The CRI container state, derived from the libcontainer status plus
    /// the recorded exit state. Call [`refresh`](Self::refresh) first for
    /// a current answer.
    pub fn cri_state(&self) -> ContainerState {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        // A dead init process only becomes EXITED once the log pumps have
        // drained: readers treat EXITED as "the log is complete".
        let exited = self.logs_flushed.load(Ordering::Acquire);
        match self.container.status() {
            ContainerStatus::Creating | ContainerStatus::Created => {
                ContainerState::ContainerCreated
            }
            ContainerStatus::Running | ContainerStatus::Paused => {
                // The init process may already be reaped (exit recorded)
                // while the libcontainer state file still says running.
                if state.finished_at != 0 && exited {
                    ContainerState::ContainerExited
                } else {
                    ContainerState::ContainerRunning
                }
            }
            ContainerStatus::Stopped => {
                if exited {
                    ContainerState::ContainerExited
                } else {
                    ContainerState::ContainerRunning
                }
            }
        }
    }

    pub fn start(&mut self, pod_dir: &Path) -> Result<()> {
        self.container.start().map_err(|e| {
            RuntimeServiceError::ContainerError {
                container_id: self.spec.id.clone(),
                operation: "start",
                error: e.to_string(),
            }
        })?;
        {
            let mut state =
                self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.started_at =
                Utc::now().timestamp_nanos_opt().unwrap_or_default();
            state.cgroup_dir = self
                .container
                .pid()
                .and_then(|pid| cgroup_dir_of_pid(pid.as_raw()))
                .map(|dir| dir.display().to_string())
                .unwrap_or_default();
        }
        self.save(pod_dir)
    }

    /// Send `signal` to the container's init process (and its cgroup).
    pub fn kill(&mut self, signal: Signal) -> Result<()> {
        self.container.kill(signal, true).map_err(|e| {
            RuntimeServiceError::ContainerError {
                container_id: self.spec.id.clone(),
                operation: "kill",
                error: e.to_string(),
            }
        })
    }

    /// Force-delete the container: kills a still-running init process and
    /// removes the libcontainer state and cgroup.
    pub fn delete(&mut self) -> Result<()> {
        self.container.delete(true).map_err(|e| {
            RuntimeServiceError::ContainerError {
                container_id: self.spec.id.clone(),
                operation: "delete",
                error: e.to_string(),
            }
        })
    }

    /// Reopen the CRI log file (log rotation support). A container without
    /// a live log sink accepts the call as a no-op per the CRI contract.
    pub async fn reopen_log(&self) -> Result<()> {
        if let Some(log) = &self.log {
            log.reopen().await.map_err(|e| {
                RuntimeServiceError::ContainerError {
                    container_id: self.spec.id.clone(),
                    operation: "reopen log",
                    error: e.to_string(),
                }
            })?;
        }
        Ok(())
    }

    /// Full path of the container's log file: the sandbox `log_directory`
    /// joined with the container's relative `log_path`, per the CRI
    /// `ContainerStatus.log_path` contract. Empty when no log path was
    /// configured.
    fn full_log_path(&self) -> String {
        let log_path = &self.spec.config.log_path;
        if log_path.is_empty() {
            return String::new();
        }
        Path::new(&self.spec.log_directory)
            .join(log_path)
            .display()
            .to_string()
    }

    /// The full status message for `ContainerStatus`.
    pub fn status(&self) -> CriContainerStatus {
        let state = self.runtime_state();
        let message = if state.reason == "Error" {
            format!("container exited with code {}", state.exit_code)
        } else {
            String::new()
        };
        CriContainerStatus {
            id: self.spec.id.clone(),
            metadata: self.spec.config.metadata.clone(),
            state: self.cri_state() as i32,
            created_at: self.spec.created_at,
            started_at: state.started_at,
            finished_at: state.finished_at,
            exit_code: state.exit_code,
            image: self.spec.config.image.clone(),
            image_ref: self.spec.image_id.clone(),
            image_id: self.spec.image_id.clone(),
            reason: state.reason,
            message,
            labels: self.spec.config.labels.clone(),
            annotations: self.spec.config.annotations.clone(),
            mounts: self.spec.config.mounts.clone(),
            log_path: self.full_log_path(),
            resources: None,
            user: None,
            stop_signal: self.spec.config.stop_signal,
        }
    }

    /// The list-item view for `ListContainers`.
    pub fn to_cri_container(&self) -> CriContainer {
        CriContainer {
            id: self.spec.id.clone(),
            pod_sandbox_id: self.spec.sandbox_id.clone(),
            metadata: self.spec.config.metadata.clone(),
            image: self.spec.config.image.clone(),
            image_ref: self.spec.image_id.clone(),
            image_id: self.spec.image_id.clone(),
            state: self.cri_state() as i32,
            created_at: self.spec.created_at,
            labels: self.spec.config.labels.clone(),
            annotations: self.spec.config.annotations.clone(),
        }
    }

    /// Persist the container record into the sandbox's pod directory.
    pub fn save(&self, pod_dir: &Path) -> Result<()> {
        let persist_error =
            |error: String| RuntimeServiceError::ContainerError {
                container_id: self.spec.id.clone(),
                operation: "persist",
                error,
            };
        let record = TenantRecord {
            spec: self.spec.clone(),
            state: self.runtime_state(),
        };
        let path = record_path(pod_dir, &self.spec.id);
        let parent = path.parent().expect("record path always has a parent");
        std::fs::create_dir_all(parent)
            .map_err(|e| persist_error(e.to_string()))?;
        let contents = serde_json::to_vec_pretty(&record)
            .map_err(|e| persist_error(e.to_string()))?;
        std::fs::write(&path, contents)
            .map_err(|e| persist_error(e.to_string()))
    }

    /// The container's OCI bundle directory (config.json + rootfs).
    pub fn bundle_dir(&self) -> Option<PathBuf> {
        crate::AURAED_RUNTIME.get().map(|runtime| {
            tenant_bundle_dir(
                &runtime.bundles_dir(),
                &self.spec.sandbox_id,
                &self.spec.id,
            )
        })
    }

    /// The container's writable layer: the rootfs inside its OCI bundle.
    pub fn bundle_rootfs(&self) -> Option<PathBuf> {
        self.bundle_dir().map(|bundle| bundle.join("rootfs"))
    }

    /// Remove the container's on-disk footprint: record file and bundle.
    /// Best-effort; the libcontainer state dir is removed by `delete`.
    pub fn cleanup_dirs(&self) {
        if let Some(runtime) = crate::AURAED_RUNTIME.get() {
            let pod_dir = runtime.pods_dir().join(&self.spec.sandbox_id);
            let _ = std::fs::remove_file(record_path(&pod_dir, &self.spec.id));
            let bundle = tenant_bundle_dir(
                &runtime.bundles_dir(),
                &self.spec.sandbox_id,
                &self.spec.id,
            );
            // BIDIRECTIONAL volumes are bound into the rootfs in auraed's
            // own mount namespace (see `bind_bidirectional_into_rootfs`);
            // detach any such leftover mounts so `remove_dir_all` does not
            // trip over a busy mount point. The container's namespace (and
            // its peer copy) is already gone by the time cleanup runs.
            unmount_bundle_leftovers(&bundle);
            let _ = std::fs::remove_dir_all(bundle);
        }
    }
}

fn record_path(pod_dir: &Path, container_id: &str) -> PathBuf {
    pod_dir.join(CONTAINER_RECORDS_DIRNAME).join(format!("{container_id}.json"))
}

fn tenant_bundle_dir(
    bundles_dir: &Path,
    sandbox_id: &str,
    container_id: &str,
) -> PathBuf {
    bundles_dir.join(sandbox_id).join(TENANT_BUNDLES_DIRNAME).join(container_id)
}

/// Open the CRI log sink for a container, when the kubelet configured one
/// (`PodSandboxConfig.log_directory` + `ContainerConfig.log_path`).
async fn log_sink(
    sandbox: &SandboxContext<'_>,
    config: &ContainerConfig,
) -> std::io::Result<Option<LogSink>> {
    let log_directory = &sandbox.sandbox_config.log_directory;
    if log_directory.is_empty() || config.log_path.is_empty() {
        return Ok(None);
    }
    let path = Path::new(log_directory).join(&config.log_path);
    Ok(Some(LogSink::open(path).await?))
}

/// Record the container's exit status the moment its init process dies.
/// Holds the [`pid_registry`] guard so the global SIGCHLD reaper cannot
/// consume the status first; the guard drops when the status is consumed.
fn spawn_exit_waiter(
    pid: Pid,
    managed_pid: pid_registry::ManagedPid,
    state: Arc<Mutex<TenantRuntimeState>>,
    spec: TenantSpec,
    record_file: PathBuf,
) {
    let _task = tokio::task::spawn_blocking(move || {
        let status = loop {
            match waitpid(pid, None) {
                Ok(status) => break status,
                Err(Errno::EINTR) => continue,
                Err(e) => {
                    // ECHILD: the status was consumed elsewhere (or we
                    // restarted and the process was never our child).
                    warn!(
                        "exit waiter for container '{}' failed: {e}",
                        spec.id
                    );
                    drop(managed_pid);
                    return;
                }
            }
        };
        let (exit_code, reason) = match status {
            WaitStatus::Exited(_, code) => {
                (code, if code == 0 { "Completed" } else { "Error" })
            }
            WaitStatus::Signaled(_, signal, _) => {
                (128 + signal as i32, "Error")
            }
            other => {
                warn!(
                    "unexpected wait status for container '{}': {other:?}",
                    spec.id
                );
                (255, "Unknown")
            }
        };
        // The status is consumed; the pid may be recycled from here on.
        drop(managed_pid);

        let recorded = {
            let mut state = state.lock().unwrap_or_else(|e| e.into_inner());
            state.finished_at =
                Utc::now().timestamp_nanos_opt().unwrap_or_default();
            state.exit_code = exit_code;
            // A non-zero exit whose cgroup recorded an OOM kill is
            // reported as OOMKilled, the reason the kubelet keys on.
            state.reason = if exit_code != 0 && oom_killed(&state.cgroup_dir) {
                "OOMKilled".to_string()
            } else {
                reason.to_string()
            };
            state.clone()
        };
        let record = TenantRecord { spec, state: recorded };
        match serde_json::to_vec_pretty(&record) {
            Ok(contents) => {
                if let Err(e) = std::fs::write(&record_file, contents) {
                    warn!(
                        "failed to persist exit of container '{}': {e}",
                        record.spec.id
                    );
                }
            }
            Err(e) => warn!("failed to serialize container record: {e}"),
        }
    });
}

/// The OCI runtime spec for a tenant container plus the mount fixups that
/// cannot be expressed in the spec itself.
struct TenantOciSpec {
    spec: Spec,
    /// Container paths of readonly mounts with `recursive_read_only`
    /// unset: mounted writable and remounted read-only (top mount only)
    /// after the container is created.
    nonrecursive_ro: Vec<String>,
    /// BIDIRECTIONAL (rshared) mounts as `(host_path, container_path)`.
    /// These are deliberately kept out of the OCI spec above and bound into
    /// the rootfs by auraed itself (see [`bind_bidirectional_into_rootfs`]):
    /// youki's new-mount-API path downgrades a bind of a shared source to a
    /// slave, which cannot carry container→host propagation.
    bidirectional_mounts: Vec<(String, String)>,
}

/// Render an error together with its full `source()` chain. youki's
/// `LibcontainerError` `Display` collapses low-level failures to a generic
/// "failed syscall"; the wrapped source carries the actual syscall name and
/// errno, which is what makes a container-create failure diagnosable.
fn format_error_chain(error: &dyn std::error::Error) -> String {
    let mut message = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let cause_text = cause.to_string();
        // Skip redundant links that just repeat the parent's Display.
        if !message.ends_with(&cause_text) {
            message.push_str(": ");
            message.push_str(&cause_text);
        }
        source = cause.source();
    }
    message
}

/// Build the OCI runtime spec for a tenant container: the kubelet's
/// `ContainerConfig` layered over the image's execution defaults, joining
/// the sandbox init container's network/IPC/UTS namespaces.
fn build_tenant_spec(
    sandbox: &SandboxContext<'_>,
    config: &ContainerConfig,
    image: &ImageExecConfig,
    image_record: &ImageRecord,
    rootfs: &Path,
) -> std::result::Result<TenantOciSpec, OciSpecError> {
    let security_context =
        config.linux.as_ref().and_then(|linux| linux.security_context.as_ref());
    let privileged = security_context.is_some_and(|sc| sc.privileged);

    let args = resolve_args(config, image)?;
    let env = resolve_env(config, image);
    let cwd = if !config.working_dir.is_empty() {
        config.working_dir.clone()
    } else if !image.working_dir.is_empty() {
        image.working_dir.clone()
    } else {
        "/".to_string()
    };

    // uid/gid: the kubelet's numeric security context wins, then its
    // user name (which MUST resolve in the image per the CRI contract),
    // then the image's own user (numeric or resolved name), then root.
    let run_as_group = match security_context.and_then(|sc| sc.run_as_group) {
        Some(run_as_group) => {
            Some(u32::try_from(run_as_group.value).map_err(|_| {
                OciSpecError::Other(format!(
                    "invalid run_as_group gid: {}",
                    run_as_group.value
                ))
            })?)
        }
        None => None,
    };
    let (uid, gid) = match security_context.and_then(|sc| sc.run_as_user) {
        Some(run_as_user) => {
            let uid = u32::try_from(run_as_user.value).map_err(|_| {
                OciSpecError::Other(format!(
                    "invalid run_as_user uid: {}",
                    run_as_user.value
                ))
            })?;
            (uid, run_as_group.unwrap_or(uid))
        }
        None => match security_context
            .map(|sc| sc.run_as_username.as_str())
            .filter(|name| !name.is_empty())
        {
            Some(username) => {
                let (uid, passwd_gid) = resolve_passwd_user(rootfs, username)
                    .ok_or_else(|| {
                    OciSpecError::Other(format!(
                        "run_as_username '{username}' not found in the \
                         image's /etc/passwd"
                    ))
                })?;
                (uid, run_as_group.unwrap_or(passwd_gid))
            }
            None => {
                if run_as_group.is_some() {
                    return Err(OciSpecError::Other(
                        "run_as_group requires run_as_user or run_as_username"
                            .to_string(),
                    ));
                }
                match image_record.uid.and_then(|uid| u32::try_from(uid).ok())
                {
                    Some(uid) => (uid, uid),
                    None if !image_record.username.is_empty() => {
                        resolve_passwd_user(rootfs, &image_record.username)
                            .unwrap_or((0, 0))
                    }
                    None => (0, 0),
                }
            }
        },
    };
    let additional_gids: Vec<u32> = security_context
        .map(|sc| {
            sc.supplemental_groups
                .iter()
                .filter_map(|gid| u32::try_from(*gid).ok())
                .collect()
        })
        .unwrap_or_default();

    let capabilities = resolve_capabilities(
        security_context.and_then(|sc| sc.capabilities.as_ref()),
        privileged,
    )?;
    let mut capability_set: std::collections::HashSet<Capability> =
        capabilities.into_iter().collect();
    // Never request a capability auraed does not itself hold: youki would
    // fail its `capset` with EPERM and the container would never start.
    if let Some(available) = host_bounding_capabilities() {
        capability_set.retain(|capability| available.contains(capability));
    }

    // Resolve the container's seccomp profile up front: it drives
    // `no_new_privileges` below. Loading a seccomp filter with the
    // `seccomp(2)` syscall requires either CAP_SYS_ADMIN or the caller's
    // `no_new_privs` bit set. youki applies the filter after dropping to
    // the container's (unprivileged) capability set, so without
    // `no_new_privs` the load fails with EACCES ("failed to load seccomp
    // context"). Force the bit on whenever a profile is present, matching
    // what the kernel demands of an unprivileged seccomp user.
    let seccomp =
        super::seccomp::resolve_seccomp(security_context, privileged)
            .map_err(OciSpecError::Other)?;

    let no_new_privs = seccomp.is_some()
        || security_context.map(|sc| sc.no_new_privs).unwrap_or(false);

    let process = ProcessBuilder::default()
        .terminal(false)
        .user(
            UserBuilder::default()
                .uid(uid)
                .gid(gid)
                .additional_gids(additional_gids)
                .build()?,
        )
        .args(args)
        .env(env)
        .cwd(cwd)
        .capabilities(
            oci_spec::runtime::LinuxCapabilitiesBuilder::default()
                .bounding(capability_set.clone())
                .effective(capability_set.clone())
                .inheritable(capability_set.clone())
                .permitted(capability_set.clone())
                .ambient(capability_set)
                .build()?,
        )
        .no_new_privileges(no_new_privs)
        .build()?;

    let readonly_rootfs = security_context.is_some_and(|sc| sc.readonly_rootfs);

    let mut mounts = default_tenant_mounts(privileged);
    let mut nonrecursive_ro = Vec::new();
    let mut bidirectional_mounts = Vec::new();
    for mount in &config.mounts {
        // A BIDIRECTIONAL (rshared) mount needs true shared-peer membership
        // with its host source so events propagate host↔container. youki
        // sets bind mounts up through open_tree(OPEN_TREE_CLONE), which
        // downgrades a clone of a shared mount to a slave (host→container
        // only). Omit it from the OCI spec and bind it ourselves with the
        // old mount API instead (see `bind_bidirectional_into_rootfs`).
        if mount.propagation
            == MountPropagation::PropagationBidirectional as i32
        {
            // A recursive readonly mount must be private per the CRI
            // contract; reject the contradictory combination here, since
            // the shared cri_mount_to_oci validation is bypassed for
            // bidirectional mounts.
            if mount.recursive_read_only {
                return Err(OciSpecError::Other(format!(
                    "recursive readonly mount requires private propagation: \
                     {mount:?}"
                )));
            }
            bidirectional_mounts
                .push((mount.host_path.clone(), mount.container_path.clone()));
            continue;
        }
        mounts.push(cri_mount_to_oci(mount)?);
        if mount.readonly && !mount.recursive_read_only {
            nonrecursive_ro.push(mount.container_path.clone());
        }
    }
    // Shared/slave bind mounts only propagate if the rootfs itself is
    // not private, mirroring containerd's propagation mapping. The OCI
    // `rootfsPropagation` field takes the non-recursive names ("shared",
    // "slave", "private", "unbindable"); youki always applies them with
    // MS_REC and rejects the `r`-prefixed forms outright, so a bind mount
    // requesting rshared/rslave must map to "shared"/"slave" here or the
    // container fails to start.
    let rootfs_propagation = if config.mounts.iter().any(|mount| {
        mount.propagation
            == MountPropagation::PropagationBidirectional as i32
    }) {
        Some("shared")
    } else if config.mounts.iter().any(|mount| {
        mount.propagation
            == MountPropagation::PropagationHostToContainer as i32
    }) {
        Some("slave")
    } else {
        None
    };

    let namespaces = tenant_namespaces(
        sandbox.init_pid,
        security_context
            .and_then(|sc| sc.namespace_options.as_ref())
            .map(|options| options.pid)
            .unwrap_or(NamespaceMode::Container as i32),
    )?;

    let resources = tenant_resources(config, privileged)?;
    let cgroup_parent = sandbox
        .sandbox_config
        .linux
        .as_ref()
        .map(|linux| linux.cgroup_parent.as_str())
        .unwrap_or_default();

    let mut linux_builder =
        LinuxBuilder::default().resources(resources).namespaces(namespaces);
    if let Some(seccomp) = seccomp {
        linux_builder = linux_builder.seccomp(seccomp);
    }
    if let Some(propagation) = rootfs_propagation {
        linux_builder = linux_builder.rootfs_propagation(propagation);
    }
    if !cgroup_parent.is_empty() {
        // A sibling of the sandbox's cgroup leaf under the kubelet's
        // parent: nesting under the sandbox leaf would violate the cgroup
        // v2 no-internal-process constraint.
        let container_leaf = config
            .metadata
            .as_ref()
            .map(|metadata| format!("{}-{}", metadata.name, metadata.attempt))
            .unwrap_or_default();
        linux_builder = linux_builder.cgroups_path(PathBuf::from(format!(
            "{cgroup_parent}/{container_leaf}"
        )));
    }
    if !privileged {
        let masked_paths = security_context
            .map(|sc| sc.masked_paths.clone())
            .filter(|paths| !paths.is_empty())
            .unwrap_or_else(default_masked_paths);
        let readonly_paths = security_context
            .map(|sc| sc.readonly_paths.clone())
            .filter(|paths| !paths.is_empty())
            .unwrap_or_else(default_readonly_paths);
        linux_builder = linux_builder
            .masked_paths(masked_paths)
            .readonly_paths(readonly_paths);
    }

    let spec = SpecBuilder::default()
        .version("1.0.2-dev")
        .root(
            RootBuilder::default()
                .path("rootfs")
                .readonly(readonly_rootfs)
                .build()?,
        )
        .mounts(mounts)
        .process(process)
        .annotations(config.annotations.clone())
        .linux(linux_builder.build()?)
        .build()?;
    Ok(TenantOciSpec { spec, nonrecursive_ro, bidirectional_mounts })
}

/// The captured result of a synchronous in-container exec.
pub struct ExecResult {
    pub exit_code: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    /// The command outlived the caller's deadline and was killed.
    pub timed_out: bool,
}

/// The identity a tenant exec must assume, read from the container's OCI
/// bundle spec. The libcontainer tenant builder derives namespaces,
/// capabilities, and cgroup from the container, but defaults the process
/// identity to root unless told otherwise.
struct BundleProcess {
    uid: u32,
    gid: u32,
    additional_gids: Vec<u32>,
    env: std::collections::HashMap<String, String>,
    cwd: PathBuf,
    no_new_privileges: bool,
    /// The container's seccomp profile. youki's tenant builder drops
    /// `linux.seccomp` when adapting the spec for an exec, so the exec
    /// path applies it itself (see [`tenant_exec`]).
    seccomp: Option<oci_spec::runtime::LinuxSeccomp>,
}

fn read_bundle_process(
    bundle_dir: &Path,
) -> std::result::Result<BundleProcess, String> {
    let contents = std::fs::read(bundle_dir.join("config.json"))
        .map_err(|e| format!("reading bundle spec: {e}"))?;
    let spec: Spec = serde_json::from_slice(&contents)
        .map_err(|e| format!("parsing bundle spec: {e}"))?;
    let process = spec
        .process()
        .as_ref()
        .ok_or_else(|| "bundle spec has no process".to_string())?;
    Ok(BundleProcess {
        uid: process.user().uid(),
        gid: process.user().gid(),
        additional_gids: process
            .user()
            .additional_gids()
            .clone()
            .unwrap_or_default(),
        env: process
            .env()
            .iter()
            .flatten()
            .filter_map(|entry| {
                entry.split_once('=').map(|(k, v)| (k.into(), v.into()))
            })
            .collect(),
        cwd: process.cwd().clone(),
        no_new_privileges: process.no_new_privileges().unwrap_or(false),
        seccomp: spec
            .linux()
            .as_ref()
            .and_then(|linux| linux.seccomp().clone())
            .map(|mut seccomp| {
                // youki drops `linux.seccomp` for a tenant exec, so we
                // apply it ourselves before its setup runs — which means
                // the filter must also permit that setup's `mount` calls.
                super::seccomp::allow_exec_setup_syscalls(&mut seccomp);
                seccomp
            }),
    })
}

/// Spawn a detached libcontainer tenant process for `cmd` in the target
/// container. When the container has a seccomp profile, the spawn happens
/// in an intermediate fork that loads the filter first: seccomp filters
/// are inherited across fork/execve, so the exec process ends up
/// confined exactly like the container init (youki's tenant builder
/// itself drops `linux.seccomp` from the adapted spec). The exec process
/// reparents to auraed (the child subreaper) once the intermediate exits.
fn spawn_tenant_process(
    container_id: String,
    pod_dir: PathBuf,
    process: BundleProcess,
    cmd: Vec<String>,
    stdin_fd: Option<std::os::fd::OwnedFd>,
    stdout_fd: std::os::fd::OwnedFd,
    stderr_fd: std::os::fd::OwnedFd,
) -> std::result::Result<Pid, LibcontainerError> {
    let build = move || {
        let mut builder = ContainerBuilder::new(container_id, SyscallType::default())
            .with_stdout(stdout_fd)
            .with_stderr(stderr_fd);
        if let Some(stdin_fd) = stdin_fd {
            builder = builder.with_stdin(stdin_fd);
        }
        builder
            .with_root_path(pod_dir)?
            .as_tenant()
            .with_detach(true)
            .with_container_args(cmd)
            .with_user(Some(process.uid))
            .with_group(Some(process.gid))
            .with_additional_gids(process.additional_gids.clone())
            .with_env(process.env.clone())
            .with_cwd(Some(process.cwd.clone()))
            .with_no_new_privs(process.no_new_privileges)
            .build()
    };

    let Some(seccomp) = process.seccomp.clone() else {
        return build();
    };

    // youki clones the tenant init with CLONE_PARENT, so it becomes a
    // child of *this* intermediate, not of auraed. When the intermediate
    // exits below, an un-adopted init would reparent to pid 1 (auraed is
    // not pid 1 in the CRI Daemon context) and the `waitpid` in
    // `tenant_exec` would then fail with ECHILD, losing the exit status
    // and output. Marking auraed a child subreaper keeps the reparented
    // init on auraed so the exec waiter can still reap it. Process-wide
    // and idempotent; the direct (no-seccomp) path above needs nothing
    // since youki clones that init as auraed's own child.
    let _ = nix::sys::prctl::set_child_subreaper(true);

    // Intermediate fork: load the filter, then spawn the tenant under it.
    let (read_fd, write_fd) = nix::unistd::pipe()
        .map_err(|e| LibcontainerError::Other(format!("exec pipe: {e}")))?;
    match unsafe { nix::unistd::fork() }
        .map_err(|e| LibcontainerError::Other(format!("exec fork: {e}")))?
    {
        nix::unistd::ForkResult::Child => {
            drop(read_fd);
            let code = match libcontainer::seccomp::initialize_seccomp(
                &seccomp,
            )
            .map_err(|e| e.to_string())
            .and_then(|_notify_fd| build().map_err(|e| e.to_string()))
            {
                Ok(pid) => {
                    let bytes = pid.as_raw().to_ne_bytes();
                    if nix::unistd::write(&write_fd, &bytes).is_ok() {
                        0
                    } else {
                        1
                    }
                }
                Err(e) => {
                    // Best effort: the parent reports a generic failure.
                    eprintln!("exec intermediate failed: {e}");
                    1
                }
            };
            std::process::exit(code);
        }
        nix::unistd::ForkResult::Parent { child } => {
            drop(write_fd);
            let mut bytes = [0u8; 4];
            let read = {
                use std::os::fd::AsRawFd;
                nix::unistd::read(read_fd.as_raw_fd(), &mut bytes)
            };
            // Reap the intermediate regardless of the outcome.
            let _ = waitpid(child, None);
            match read {
                Ok(4) => Ok(Pid::from_raw(i32::from_ne_bytes(bytes))),
                _ => Err(LibcontainerError::Other(
                    "exec failed in seccomp intermediate".to_string(),
                )),
            }
        }
    }
}

/// Run a command to completion inside a running container as a
/// libcontainer tenant process: it joins the container's namespaces and
/// cgroup and runs with the container's user, groups, capabilities,
/// environment, and no_new_privileges — the identity exec probes observe.
/// On timeout the process (group) is killed and `timed_out` is set.
pub(crate) async fn tenant_exec(
    container_id: String,
    pod_dir: PathBuf,
    bundle_dir: PathBuf,
    cmd: Vec<String>,
    timeout: Option<std::time::Duration>,
) -> std::result::Result<ExecResult, String> {
    let process = read_bundle_process(&bundle_dir)?;

    let (stdout_pump, stdout_fd) =
        LogSink::stdio_pipe().map_err(|e| e.to_string())?;
    let (stderr_pump, stderr_fd) =
        LogSink::stdio_pipe().map_err(|e| e.to_string())?;

    // The tenant build forks and then blocks on the exec process reaching
    // its execve, so it must run off the async runtime.
    let (pid, guard) = tokio::task::spawn_blocking(move || {
        pid_registry::register_spawn(
            || {
                spawn_tenant_process(
                    container_id,
                    pod_dir,
                    process,
                    cmd,
                    None,
                    stdout_fd,
                    stderr_fd,
                )
            },
            |pid: &Pid| Some(*pid),
        )
    })
    .await
    .map_err(|e| format!("exec spawn task failed: {e}"))?
    .map_err(|e| format!("failed to exec in container: {e}"))?;
    let Some(guard) = guard else {
        return Err("exec process has no pid".to_string());
    };

    let mut stdout_task = tokio::spawn(read_stream(stdout_pump));
    let mut stderr_task = tokio::spawn(read_stream(stderr_pump));
    let mut wait_task = tokio::task::spawn_blocking(move || {
        let status = loop {
            match waitpid(pid, None) {
                Ok(status) => break Ok(status),
                Err(Errno::EINTR) => continue,
                Err(e) => break Err(format!("waiting for exec process: {e}")),
            }
        };
        drop(guard);
        status
    });

    let join_error = |e: tokio::task::JoinError| format!("exec wait: {e}");
    let (status, timed_out) = match timeout {
        Some(timeout) => {
            match tokio::time::timeout(timeout, &mut wait_task).await {
                Ok(joined) => (joined.map_err(join_error)??, false),
                Err(_) => {
                    // Kill the whole exec process group (the tenant init
                    // is a session leader) so grandchildren die too, then
                    // reap.
                    let _ = nix::sys::signal::killpg(pid, Signal::SIGKILL);
                    let _ = nix::sys::signal::kill(pid, Signal::SIGKILL);
                    (wait_task.await.map_err(join_error)??, true)
                }
            }
        }
        None => (wait_task.await.map_err(join_error)??, false),
    };
    let exit_code = match status {
        WaitStatus::Exited(_, code) => code,
        WaitStatus::Signaled(_, signal, _) => 128 + signal as i32,
        _ => 255,
    };

    // The pipes hit EOF when the last process holding them exits; guard
    // with a timeout against strays that inherited the fds and live on.
    let collect = std::time::Duration::from_secs(5);
    let stdout = tokio::time::timeout(collect, &mut stdout_task)
        .await
        .ok()
        .and_then(|joined| joined.ok())
        .unwrap_or_default();
    let stderr = tokio::time::timeout(collect, &mut stderr_task)
        .await
        .ok()
        .and_then(|joined| joined.ok())
        .unwrap_or_default();
    stdout_task.abort();
    stderr_task.abort();

    Ok(ExecResult { exit_code, stdout, stderr, timed_out })
}

/// Live stdio of a streaming exec (`Exec` RPC): the process's stdin writer,
/// its stdout/stderr readers, and a handle resolving to its exit code.
pub(crate) struct ExecStreams {
    pub stdin: Option<tokio::net::unix::pipe::Sender>,
    pub stdout: tokio::net::unix::pipe::Receiver,
    /// `None` with a TTY, where stderr is merged into stdout.
    pub stderr: Option<tokio::net::unix::pipe::Receiver>,
    pub wait: tokio::task::JoinHandle<i32>,
}

/// Spawn a command inside a running container as a libcontainer tenant
/// process, returning its live stdio for the CRI streaming server to splice
/// to the client. Unlike [`tenant_exec`] (the one-shot `ExecSync` path), the
/// streams are handed back rather than buffered, and the exit code is
/// delivered through the returned `wait` handle.
pub(crate) async fn tenant_exec_stream(
    container_id: String,
    pod_dir: PathBuf,
    bundle_dir: PathBuf,
    cmd: Vec<String>,
    stdin: bool,
    tty: bool,
) -> std::result::Result<ExecStreams, String> {
    let process = read_bundle_process(&bundle_dir)?;

    let (stdout_recv, stdout_fd) =
        LogSink::stdio_pipe().map_err(|e| e.to_string())?;
    // With a TTY there is no separate stderr channel: point the process's
    // stderr at the same pipe as stdout so the merged output streams as one.
    let (stderr_recv, stderr_fd) = if tty {
        let dup = stdout_fd.try_clone().map_err(|e| e.to_string())?;
        (None, dup)
    } else {
        let (recv, fd) = LogSink::stdio_pipe().map_err(|e| e.to_string())?;
        (Some(recv), fd)
    };
    let (stdin_sender, stdin_fd) = if stdin {
        let (read_fd, write_fd) =
            nix::unistd::pipe().map_err(|e| format!("exec stdin pipe: {e}"))?;
        let sender = tokio::net::unix::pipe::Sender::from_owned_fd(write_fd)
            .map_err(|e| format!("exec stdin sender: {e}"))?;
        (Some(sender), Some(read_fd))
    } else {
        (None, None)
    };

    let (pid, guard) = tokio::task::spawn_blocking(move || {
        pid_registry::register_spawn(
            || {
                spawn_tenant_process(
                    container_id,
                    pod_dir,
                    process,
                    cmd,
                    stdin_fd,
                    stdout_fd,
                    stderr_fd,
                )
            },
            |pid: &Pid| Some(*pid),
        )
    })
    .await
    .map_err(|e| format!("exec spawn task failed: {e}"))?
    .map_err(|e| format!("failed to exec in container: {e}"))?;
    let Some(guard) = guard else {
        return Err("exec process has no pid".to_string());
    };

    let wait = tokio::task::spawn_blocking(move || {
        let code = loop {
            match waitpid(pid, None) {
                Ok(WaitStatus::Exited(_, code)) => break code,
                Ok(WaitStatus::Signaled(_, signal, _)) => {
                    break 128 + signal as i32;
                }
                Ok(_) => break 255,
                Err(Errno::EINTR) => continue,
                Err(_) => break 255,
            }
        };
        drop(guard);
        code
    });

    Ok(ExecStreams { stdin: stdin_sender, stdout: stdout_recv, stderr: stderr_recv, wait })
}

/// Read one exec stdio stream to EOF.
async fn read_stream(
    mut receiver: tokio::net::unix::pipe::Receiver,
) -> Vec<u8> {
    use tokio::io::AsyncReadExt;
    let mut collected = Vec::new();
    let _ = receiver.read_to_end(&mut collected).await;
    collected
}

/// Read whatever the container stdio pipes hold after a failed create,
/// giving the dying init process a moment to flush. The libcontainer init
/// logs the underlying errno through the inherited tracing subscriber,
/// whose output lands on the redirected container stdio.
async fn capture_stdio(
    stdout: &mut tokio::net::unix::pipe::Receiver,
    stderr: &mut tokio::net::unix::pipe::Receiver,
) -> String {
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let mut captured = Vec::new();
    for receiver in [stdout, stderr] {
        let mut buffer = [0u8; 4096];
        while captured.len() < 8192 {
            match receiver.try_read(&mut buffer) {
                Ok(0) | Err(_) => break,
                Ok(n) => captured.extend_from_slice(&buffer[..n]),
            }
        }
    }
    String::from_utf8_lossy(&captured)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(2048)
        .collect()
}

/// Remount `paths` read-only — top mount only (`MS_REMOUNT|MS_BIND|
/// MS_RDONLY`) — inside the mount namespace of `pid`, a created (paused)
/// container init process. Runs in a forked child: setns(2) with a mount
/// namespace is per-process and forbidden for threads sharing fs state,
/// which every tokio worker does.
fn remount_readonly_nonrecursive(
    pid: i32,
    paths: &[String],
) -> std::result::Result<(), String> {
    let ns = std::fs::File::open(format!("/proc/{pid}/ns/mnt"))
        .map_err(|e| format!("opening mount namespace of pid {pid}: {e}"))?;
    let dests: Vec<std::ffi::CString> = paths
        .iter()
        .map(|path| std::ffi::CString::new(path.as_str()))
        .collect::<std::result::Result<_, _>>()
        .map_err(|e| format!("invalid mount path: {e}"))?;

    let (child, guard) = pid_registry::register_spawn(
        || match unsafe { nix::unistd::fork() } {
            Ok(nix::unistd::ForkResult::Child) => {
                // Forked from a multithreaded process: only async-signal-
                // safe calls from here (setns, mount, _exit).
                let mut ok = nix::sched::setns(
                    &ns,
                    nix::sched::CloneFlags::CLONE_NEWNS,
                )
                .is_ok();
                for dest in &dests {
                    ok = ok
                        && unsafe {
                            libc::mount(
                                std::ptr::null(),
                                dest.as_ptr(),
                                std::ptr::null(),
                                libc::MS_REMOUNT
                                    | libc::MS_BIND
                                    | libc::MS_RDONLY,
                                std::ptr::null(),
                            ) == 0
                        };
                }
                unsafe { libc::_exit(if ok { 0 } else { 1 }) }
            }
            Ok(nix::unistd::ForkResult::Parent { child }) => Ok(child),
            Err(e) => Err(format!("fork for read-only remount: {e}")),
        },
        |child: &Pid| Some(*child),
    )?;
    let status = loop {
        match waitpid(child, None) {
            Ok(status) => break status,
            Err(Errno::EINTR) => continue,
            Err(e) => {
                drop(guard);
                return Err(format!("waiting for remount helper: {e}"));
            }
        }
    };
    drop(guard);
    match status {
        WaitStatus::Exited(_, 0) => Ok(()),
        other => Err(format!(
            "read-only remount inside the container mount namespace \
             failed: {other:?}"
        )),
    }
}

/// Make `host_path` a shared subtree on the host so a BIDIRECTIONAL
/// (rshared) bind mount propagates mount events in both directions.
///
/// The kernel only carries mount events across a container/host boundary
/// when the host-side source is a member of a shared peer group. critest's
/// mount-propagation test hands us a bare directory, which is not even a
/// mount point, so it is first bind-mounted onto itself and then marked
/// recursively shared — the same sequence containerd's `ensureShared`,
/// CRI-O's `ensureSharedMount`, and Docker's `MakeShared` perform via
/// `mount --make-rshared`. Runs in auraed's own (host) mount namespace, so
/// no setns/fork dance is needed. Idempotent: an already-shared source is
/// left untouched.
fn ensure_source_shared(host_path: &str) -> std::result::Result<(), String> {
    let (is_mount_point, shared) = mount_state(host_path);
    if is_mount_point && shared {
        return Ok(());
    }
    let source = std::ffi::CString::new(host_path)
        .map_err(|e| format!("invalid mount source '{host_path}': {e}"))?;
    // mount(2) with MS_SHARED requires a mount point; a plain directory
    // must be bind-mounted onto itself first.
    if !is_mount_point {
        let rc = unsafe {
            libc::mount(
                source.as_ptr(),
                source.as_ptr(),
                std::ptr::null(),
                libc::MS_BIND | libc::MS_REC,
                std::ptr::null(),
            )
        };
        if rc != 0 {
            return Err(format!(
                "bind-mounting shared source '{host_path}' onto itself: {}",
                std::io::Error::last_os_error()
            ));
        }
    }
    let rc = unsafe {
        libc::mount(
            std::ptr::null(),
            source.as_ptr(),
            std::ptr::null(),
            libc::MS_SHARED | libc::MS_REC,
            std::ptr::null(),
        )
    };
    if rc != 0 {
        return Err(format!(
            "marking mount source '{host_path}' shared: {}",
            std::io::Error::last_os_error()
        ));
    }
    Ok(())
}

/// Bind a BIDIRECTIONAL volume's `host_path` onto `container_path` inside
/// the container rootfs using the old mount API (`MS_BIND | MS_REC`), which
/// — unlike youki's `open_tree(OPEN_TREE_CLONE)` path — makes the new mount
/// a true peer of the (already-shared) source's peer group rather than a
/// slave. Called before youki clones the container mount namespace, so
/// `CLONE_NEWNS` copies the mount into the container preserving that peer
/// membership; with `rootfsPropagation = shared` the container's copy stays
/// a peer, giving mount-event propagation in both directions.
fn bind_bidirectional_into_rootfs(
    rootfs: &Path,
    host_path: &str,
    container_path: &str,
) -> std::result::Result<(), String> {
    let target = rootfs.join(container_path.trim_start_matches('/'));
    // The bind target must match the source kind (dir onto dir, file onto
    // file), matching how youki materializes mount points.
    let source_is_dir = std::fs::metadata(host_path)
        .map_err(|e| format!("stat mount source '{host_path}': {e}"))?
        .is_dir();
    if source_is_dir {
        std::fs::create_dir_all(&target).map_err(|e| {
            format!("creating mount point '{}': {e}", target.display())
        })?;
    } else {
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                format!("creating mount point parent '{}': {e}", parent.display())
            })?;
        }
        if !target.exists() {
            let _file = std::fs::File::create(&target).map_err(|e| {
                format!("creating mount point '{}': {e}", target.display())
            })?;
        }
    }
    let source = std::ffi::CString::new(host_path)
        .map_err(|e| format!("invalid mount source '{host_path}': {e}"))?;
    let dest = std::ffi::CString::new(
        target.to_str().ok_or_else(|| {
            format!("non-UTF-8 mount target '{}'", target.display())
        })?,
    )
    .map_err(|e| format!("invalid mount target: {e}"))?;
    let rc = unsafe {
        libc::mount(
            source.as_ptr(),
            dest.as_ptr(),
            std::ptr::null(),
            libc::MS_BIND | libc::MS_REC,
            std::ptr::null(),
        )
    };
    if rc != 0 {
        return Err(format!(
            "bind-mounting bidirectional volume '{host_path}' -> '{}': {}",
            target.display(),
            std::io::Error::last_os_error()
        ));
    }
    Ok(())
}

/// Lazily unmount every mount point at or under `bundle` in auraed's mount
/// namespace, deepest first. Used at container teardown to detach the
/// bidirectional-volume binds `bind_bidirectional_into_rootfs` leaves in
/// auraed's namespace before the bundle directory is removed. Best-effort.
fn unmount_bundle_leftovers(bundle: &Path) {
    let Ok(contents) = std::fs::read_to_string("/proc/self/mountinfo") else {
        return;
    };
    let prefix = bundle.to_string_lossy();
    let mut mountpoints: Vec<&str> = contents
        .lines()
        .filter_map(|line| {
            let (head, _) = line.split_once(" - ")?;
            let mount_point = head.split(' ').nth(4)?;
            (mount_point == prefix
                || mount_point.starts_with(&format!("{prefix}/")))
            .then_some(mount_point)
        })
        .collect();
    // Deepest paths first so child mounts detach before their parents.
    mountpoints.sort_by(|a, b| b.len().cmp(&a.len()));
    for mount_point in mountpoints {
        if let Ok(target) = std::ffi::CString::new(mount_point) {
            let _ = unsafe { libc::umount2(target.as_ptr(), libc::MNT_DETACH) };
        }
    }
}

/// Inspect `/proc/self/mountinfo` for `path`, returning whether it is
/// itself a mount point and whether that mount point is a shared
/// peer-group member. A mount is shared when its optional fields (between
/// the mount point and the ` - ` separator) carry a `shared:N` tag.
fn mount_state(path: &str) -> (bool, bool) {
    let Ok(contents) = std::fs::read_to_string("/proc/self/mountinfo") else {
        return (false, false);
    };
    parse_mount_state(&contents, path)
}

/// Pure core of [`mount_state`], split out so it can be unit-tested
/// against a captured mountinfo without touching `/proc`.
fn parse_mount_state(mountinfo: &str, path: &str) -> (bool, bool) {
    for line in mountinfo.lines() {
        // Everything before " - " holds the fixed fields plus the
        // variable-length optional tags; the mount point is field 5.
        let Some((head, _)) = line.split_once(" - ") else {
            continue;
        };
        let mut fields = head.split(' ');
        let Some(mount_point) = fields.nth(4) else {
            continue;
        };
        if mount_point != path {
            continue;
        }
        // `fields` now yields the optional tags (index 5 onward).
        let shared = fields.any(|tag| tag.starts_with("shared:"));
        return (true, shared);
    }
    (false, false)
}

/// True if the cgroup at `cgroup_dir` recorded at least one OOM kill.
fn oom_killed(cgroup_dir: &str) -> bool {
    if cgroup_dir.is_empty() {
        return false;
    }
    let Ok(contents) =
        std::fs::read_to_string(Path::new(cgroup_dir).join("memory.events"))
    else {
        return false;
    };
    contents.lines().any(|line| {
        line.split_once(' ').is_some_and(|(key, value)| {
            (key == "oom_kill" || key == "oom_group_kill")
                && value.trim().parse::<u64>().is_ok_and(|count| count > 0)
        })
    })
}

/// The cgroup v2 directory of a process, resolved from
/// `/proc/<pid>/cgroup` (the `0::/<path>` line on a cgroup v2 host).
pub(crate) fn cgroup_dir_of_pid(pid: i32) -> Option<PathBuf> {
    let contents =
        std::fs::read_to_string(format!("/proc/{pid}/cgroup")).ok()?;
    let path = contents.lines().find_map(|line| line.strip_prefix("0::"))?;
    Some(Path::new("/sys/fs/cgroup").join(path.trim().trim_start_matches('/')))
}

/// Resolve a user name against the image rootfs's `/etc/passwd`, returning
/// its uid and primary gid.
fn resolve_passwd_user(rootfs: &Path, username: &str) -> Option<(u32, u32)> {
    let passwd = std::fs::read_to_string(rootfs.join("etc/passwd")).ok()?;
    passwd.lines().find_map(|line| {
        let mut fields = line.split(':');
        let name = fields.next()?;
        if name != username {
            return None;
        }
        let _password = fields.next()?;
        let uid = fields.next()?.parse().ok()?;
        let gid = fields.next()?.parse().ok()?;
        Some((uid, gid))
    })
}

/// CRI/docker command semantics: `command` overrides the image
/// `Entrypoint`, `args` override the image `Cmd`, and the image `Cmd` is
/// dropped as soon as `command` is set.
fn resolve_args(
    config: &ContainerConfig,
    image: &ImageExecConfig,
) -> std::result::Result<Vec<String>, OciSpecError> {
    let args: Vec<String> = if !config.command.is_empty() {
        config.command.iter().chain(config.args.iter()).cloned().collect()
    } else {
        let tail =
            if config.args.is_empty() { &image.cmd } else { &config.args };
        image.entrypoint.iter().chain(tail.iter()).cloned().collect()
    };
    if args.is_empty() {
        return Err(OciSpecError::Other(
            "no command: the container config and the image both specify none"
                .to_string(),
        ));
    }
    Ok(args)
}

/// Image env first, kubelet env second (overriding by key), and a default
/// PATH when neither provides one.
fn resolve_env(
    config: &ContainerConfig,
    image: &ImageExecConfig,
) -> Vec<String> {
    let mut merged: Vec<(String, String)> = Vec::new();
    let mut upsert = |key: &str, value: &str| match merged
        .iter_mut()
        .find(|(k, _)| k == key)
    {
        Some((_, existing)) => *existing = value.to_string(),
        None => merged.push((key.to_string(), value.to_string())),
    };
    for entry in &image.env {
        if let Some((key, value)) = entry.split_once('=') {
            upsert(key, value);
        }
    }
    for entry in &config.envs {
        // v1.36 made env values `bytes`; the OCI spec wants strings.
        upsert(&entry.key, &String::from_utf8_lossy(&entry.value));
    }
    if !merged.iter().any(|(k, _)| k == "PATH") {
        merged.push((
            "PATH".to_string(),
            "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
                .to_string(),
        ));
    }
    merged.into_iter().map(|(k, v)| format!("{k}={v}")).collect()
}

/// The container's capability set: the default (or full, when privileged)
/// set plus `add_capabilities` minus `drop_capabilities`, honoring the CRI
/// `ALL` keyword in both lists.
fn resolve_capabilities(
    capabilities: Option<&proto::cri::Capability>,
    privileged: bool,
) -> std::result::Result<Vec<Capability>, OciSpecError> {
    let mut set: Vec<Capability> = if privileged {
        ALL_CAPABILITIES.to_vec()
    } else {
        DEFAULT_CAPABILITIES.to_vec()
    };
    let Some(capabilities) = capabilities else {
        return Ok(set);
    };
    let parse = |name: &str| {
        let normalized = name.to_uppercase();
        let normalized = normalized.strip_prefix("CAP_").unwrap_or(&normalized);
        Capability::from_str(normalized).map_err(|_| {
            OciSpecError::Other(format!("unknown capability '{name}'"))
        })
    };
    for name in &capabilities.drop_capabilities {
        if name.eq_ignore_ascii_case("ALL") {
            set.clear();
        } else {
            let capability = parse(name)?;
            set.retain(|c| *c != capability);
        }
    }
    for name in &capabilities.add_capabilities {
        if name.eq_ignore_ascii_case("ALL") {
            set = ALL_CAPABILITIES.to_vec();
        } else {
            let capability = parse(name)?;
            if !set.contains(&capability) {
                set.push(capability);
            }
        }
    }
    Ok(set)
}

/// The Linux capability bit number of an OCI capability. Exhaustive over
/// oci-spec's `Capability`; a future capability added upstream is a
/// compile error here, forcing this table to be kept current.
fn capability_bit(capability: Capability) -> u8 {
    match capability {
        Capability::Chown => 0,
        Capability::DacOverride => 1,
        Capability::DacReadSearch => 2,
        Capability::Fowner => 3,
        Capability::Fsetid => 4,
        Capability::Kill => 5,
        Capability::Setgid => 6,
        Capability::Setuid => 7,
        Capability::Setpcap => 8,
        Capability::LinuxImmutable => 9,
        Capability::NetBindService => 10,
        Capability::NetBroadcast => 11,
        Capability::NetAdmin => 12,
        Capability::NetRaw => 13,
        Capability::IpcLock => 14,
        Capability::IpcOwner => 15,
        Capability::SysModule => 16,
        Capability::SysRawio => 17,
        Capability::SysChroot => 18,
        Capability::SysPtrace => 19,
        Capability::SysPacct => 20,
        Capability::SysAdmin => 21,
        Capability::SysBoot => 22,
        Capability::SysNice => 23,
        Capability::SysResource => 24,
        Capability::SysTime => 25,
        Capability::SysTtyConfig => 26,
        Capability::Mknod => 27,
        Capability::Lease => 28,
        Capability::AuditWrite => 29,
        Capability::AuditControl => 30,
        Capability::Setfcap => 31,
        Capability::MacOverride => 32,
        Capability::MacAdmin => 33,
        Capability::Syslog => 34,
        Capability::WakeAlarm => 35,
        Capability::BlockSuspend => 36,
        Capability::AuditRead => 37,
        Capability::Perfmon => 38,
        Capability::Bpf => 39,
        Capability::CheckpointRestore => 40,
    }
}

/// The capabilities auraed itself holds, read from its `CapBnd` bounding
/// mask in `/proc/self/status`. A container can only be granted a
/// capability the runtime already holds: youki's `capset` sets the
/// container's effective set (which the kernel requires to be a subset of
/// the permitted set) to the requested caps, so naming a capability auraed
/// lacks makes the syscall fail with EPERM and the container never starts.
/// Hardened "privileged" pods routinely drop caps like CAP_SYS_MODULE and
/// CAP_SYS_BOOT from the bounding set, so the CRI `ALL`/`privileged` set
/// must be clamped to what is actually available. `None` means the mask
/// could not be read, in which case the caller leaves the set unclamped.
fn host_bounding_capabilities() -> Option<std::collections::HashSet<Capability>>
{
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let mask = status
        .lines()
        .find_map(|line| line.strip_prefix("CapBnd:"))
        .and_then(|value| u64::from_str_radix(value.trim(), 16).ok())?;
    Some(
        ALL_CAPABILITIES
            .iter()
            .copied()
            .filter(|capability| {
                mask & (1u64 << capability_bit(*capability)) != 0
            })
            .collect(),
    )
}

fn default_masked_paths() -> Vec<String> {
    [
        "/proc/acpi",
        "/proc/asound",
        "/proc/kcore",
        "/proc/keys",
        "/proc/latency_stats",
        "/proc/timer_list",
        "/sys/firmware",
        "/proc/scsi",
    ]
    .map(String::from)
    .to_vec()
}

fn default_readonly_paths() -> Vec<String> {
    ["/proc/bus", "/proc/fs", "/proc/irq", "/proc/sys", "/proc/sysrq-trigger"]
        .map(String::from)
        .to_vec()
}

fn default_tenant_mounts(privileged: bool) -> Vec<OciMount> {
    let sysfs_options = if privileged {
        vec!["nosuid", "noexec", "nodev", "rw"]
    } else {
        vec!["nosuid", "noexec", "nodev", "ro"]
    };
    [
        ("/proc", "proc", "proc", vec![]),
        (
            "/dev",
            "tmpfs",
            "tmpfs",
            vec!["nosuid", "strictatime", "mode=755", "size=65536k"],
        ),
        (
            "/dev/pts",
            "devpts",
            "devpts",
            vec![
                "nosuid",
                "noexec",
                "newinstance",
                "ptmxmode=0666",
                "mode=0620",
                "gid=5",
            ],
        ),
        (
            "/dev/shm",
            "tmpfs",
            "shm",
            vec!["nosuid", "noexec", "nodev", "mode=1777", "size=65536k"],
        ),
        ("/dev/mqueue", "mqueue", "mqueue", vec!["nosuid", "noexec", "nodev"]),
        ("/sys", "sysfs", "sysfs", sysfs_options),
    ]
    .into_iter()
    .map(|(destination, typ, source, options)| {
        MountBuilder::default()
            .destination(destination)
            .typ(typ)
            .source(source)
            .options(options.into_iter().map(String::from).collect::<Vec<_>>())
            .build()
            .expect("static tenant mount")
    })
    .collect()
}

fn cri_mount_to_oci(
    mount: &proto::cri::Mount,
) -> std::result::Result<OciMount, OciSpecError> {
    if mount.host_path.is_empty() || mount.container_path.is_empty() {
        return Err(OciSpecError::Other(format!(
            "mount requires host_path and container_path: {mount:?}"
        )));
    }
    let propagation =
        MountPropagation::try_from(mount.propagation).unwrap_or_default();
    if mount.recursive_read_only {
        // The CRI contract for recursive readonly mounts: they must be
        // readonly and private, anything else is a rejected config.
        if !mount.readonly {
            return Err(OciSpecError::Other(format!(
                "recursive readonly mount requires readonly: {mount:?}"
            )));
        }
        if propagation != MountPropagation::PropagationPrivate {
            return Err(OciSpecError::Other(format!(
                "recursive readonly mount requires private propagation: \
                 {mount:?}"
            )));
        }
    }
    let mut options = vec!["rbind".to_string()];
    options.push(
        match propagation {
            MountPropagation::PropagationHostToContainer => "rslave",
            MountPropagation::PropagationBidirectional => "rshared",
            MountPropagation::PropagationPrivate => "rprivate",
        }
        .to_string(),
    );
    // A plain readonly mount is readonly on the top mount only; youki
    // applies rbind+ro recursively, so it is mounted rw here and remounted
    // after create (see `remount_readonly_nonrecursive`). rbind+ro is
    // exactly the recursive readonly semantics.
    options.push(
        if mount.readonly && mount.recursive_read_only { "ro" } else { "rw" }
            .to_string(),
    );
    MountBuilder::default()
        .destination(&mount.container_path)
        .typ("bind")
        .source(&mount.host_path)
        .options(options)
        .build()
}

/// The tenant's namespaces: a fresh mount namespace, the sandbox init
/// container's network/IPC/UTS namespaces (joined by `/proc/<pid>/ns/*`
/// path), and a PID namespace per the container's CRI namespace mode.
fn tenant_namespaces(
    sandbox_init_pid: i32,
    pid_mode: i32,
) -> std::result::Result<Vec<LinuxNamespace>, OciSpecError> {
    let join = |typ: LinuxNamespaceType, name: &str| {
        LinuxNamespaceBuilder::default()
            .typ(typ)
            .path(PathBuf::from(format!("/proc/{sandbox_init_pid}/ns/{name}")))
            .build()
    };
    let mut namespaces = vec![
        LinuxNamespaceBuilder::default()
            .typ(LinuxNamespaceType::Mount)
            .build()?,
        join(LinuxNamespaceType::Network, "net")?,
        join(LinuxNamespaceType::Ipc, "ipc")?,
        join(LinuxNamespaceType::Uts, "uts")?,
    ];
    if pid_mode == NamespaceMode::Pod as i32 {
        namespaces.push(join(LinuxNamespaceType::Pid, "pid")?);
    } else if pid_mode != NamespaceMode::Node as i32 {
        // CONTAINER (the default): the container gets its own PID
        // namespace. NODE shares the host's, i.e. no PID namespace entry.
        namespaces.push(
            LinuxNamespaceBuilder::default()
                .typ(LinuxNamespaceType::Pid)
                .build()?,
        );
    }
    Ok(namespaces)
}

/// Map the kubelet's container resources onto OCI cgroup resources.
fn tenant_resources(
    config: &ContainerConfig,
    privileged: bool,
) -> std::result::Result<oci_spec::runtime::LinuxResources, OciSpecError> {
    let mut builder = LinuxResourcesBuilder::default().devices(vec![
        LinuxDeviceCgroupBuilder::default()
            .allow(privileged)
            .access("rwm".to_string())
            .build()?,
    ]);
    if let Some(resources) =
        config.linux.as_ref().and_then(|linux| linux.resources.as_ref())
    {
        if resources.memory_limit_in_bytes > 0 {
            let mut memory = LinuxMemoryBuilder::default()
                .limit(resources.memory_limit_in_bytes);
            // CRI swap semantics are memory+swap (cgroup v1 style);
            // libcgroups converts to the cgroup v2 swap-only value.
            if resources.memory_swap_limit_in_bytes
                >= resources.memory_limit_in_bytes
            {
                memory =
                    memory.swap(resources.memory_swap_limit_in_bytes);
            }
            builder = builder.memory(memory.build()?);
        }
        let mut cpu = LinuxCpuBuilder::default();
        let mut has_cpu = false;
        if resources.cpu_shares > 0 {
            cpu = cpu.shares(resources.cpu_shares as u64);
            has_cpu = true;
        }
        if resources.cpu_quota > 0 {
            cpu = cpu.quota(resources.cpu_quota);
            has_cpu = true;
        }
        if resources.cpu_period > 0 {
            cpu = cpu.period(resources.cpu_period as u64);
            has_cpu = true;
        }
        if !resources.cpuset_cpus.is_empty() {
            cpu = cpu.cpus(resources.cpuset_cpus.clone());
            has_cpu = true;
        }
        if has_cpu {
            builder = builder.cpu(cpu.build()?);
        }
    }
    builder.build()
}

impl TenantContainer {
    /// True if every field of the `ContainerFilter` matches (ANDed).
    pub fn matches_filter(&self, filter: &proto::cri::ContainerFilter) -> bool {
        if !filter.id.is_empty() && self.spec.id != filter.id {
            return false;
        }
        if !filter.pod_sandbox_id.is_empty()
            && self.spec.sandbox_id != filter.pod_sandbox_id
        {
            return false;
        }
        if let Some(state) = &filter.state
            && self.cri_state() as i32 != state.state
        {
            return false;
        }
        filter
            .label_selector
            .iter()
            .all(|(k, v)| self.spec.config.labels.get(k) == Some(v))
    }
}

/// Scan a sandbox's pod directory for persisted tenant records and
/// recover each. Unrecoverable records are skipped, never fatal.
pub fn recover_tenants(pod_dir: &Path) -> Vec<TenantContainer> {
    let mut tenants = Vec::new();
    let records_dir = pod_dir.join(CONTAINER_RECORDS_DIRNAME);
    let Ok(entries) = std::fs::read_dir(&records_dir) else {
        return tenants;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        match TenantContainer::recover(pod_dir, &path) {
            Ok(tenant) => tenants.push(tenant),
            Err(e) => warn!(
                "Skipping unrecoverable container record {}: {e}",
                path.display()
            ),
        }
    }
    tenants
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::cri::{
        Capability as CriCapability, ContainerMetadata, ImageSpec, KeyValue,
        LinuxContainerConfig, LinuxContainerSecurityContext,
    };

    fn image_exec_config() -> ImageExecConfig {
        ImageExecConfig {
            entrypoint: vec!["/entry".to_string()],
            cmd: vec!["default-arg".to_string()],
            env: vec!["PATH=/image/bin".to_string(), "FOO=image".to_string()],
            working_dir: "/image-wd".to_string(),
        }
    }

    fn image_record() -> ImageRecord {
        ImageRecord {
            id: "sha256:test".to_string(),
            repo_tags: vec!["busybox:1".to_string()],
            repo_digests: vec![],
            size: 0,
            uid: None,
            username: String::new(),
            blobs: vec![],
            layers: vec![],
        }
    }

    fn build_spec(
        sandbox: &SandboxContext<'_>,
        config: &ContainerConfig,
    ) -> std::result::Result<Spec, OciSpecError> {
        build_tenant_spec(
            sandbox,
            config,
            &image_exec_config(),
            &image_record(),
            Path::new("/nonexistent-rootfs"),
        )
        .map(|built| built.spec)
    }

    fn container_config() -> ContainerConfig {
        ContainerConfig {
            metadata: Some(ContainerMetadata {
                name: "web".to_string(),
                attempt: 0,
            }),
            image: Some(ImageSpec {
                image: "busybox:1".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    fn sandbox_config() -> PodSandboxConfig {
        PodSandboxConfig::default()
    }

    #[test]
    fn resolve_args_follows_docker_semantics() {
        let image = image_exec_config();
        let mut config = container_config();

        // Neither command nor args: entrypoint + cmd.
        assert_eq!(
            resolve_args(&config, &image).expect("args"),
            vec!["/entry", "default-arg"]
        );

        // Only args: entrypoint + args (image cmd dropped).
        config.args = vec!["custom".to_string()];
        assert_eq!(
            resolve_args(&config, &image).expect("args"),
            vec!["/entry", "custom"]
        );

        // Command given: image entrypoint and cmd both dropped.
        config.command = vec!["/bin/sh".to_string(), "-c".to_string()];
        assert_eq!(
            resolve_args(&config, &image).expect("args"),
            vec!["/bin/sh", "-c", "custom"]
        );

        // Nothing anywhere is an error.
        config.command.clear();
        config.args.clear();
        let empty_image = ImageExecConfig::default();
        assert!(resolve_args(&config, &empty_image).is_err());
    }

    #[test]
    fn resolve_env_kubelet_overrides_image() {
        let image = image_exec_config();
        let mut config = container_config();
        config.envs = vec![
            KeyValue { key: "FOO".to_string(), value: "kubelet".into() },
            KeyValue { key: "BAR".to_string(), value: "new".into() },
        ];
        let env = resolve_env(&config, &image);
        assert!(env.contains(&"PATH=/image/bin".to_string()));
        assert!(env.contains(&"FOO=kubelet".to_string()));
        assert!(env.contains(&"BAR=new".to_string()));
        assert!(!env.iter().any(|e| e == "FOO=image"));
    }

    #[test]
    fn resolve_env_provides_default_path() {
        let env = resolve_env(&container_config(), &ImageExecConfig::default());
        assert!(env.iter().any(|e| e.starts_with("PATH=")));
    }

    #[test]
    fn resolve_capabilities_handles_add_drop_and_all() {
        // Default set unchanged without a capability config.
        let defaults = resolve_capabilities(None, false).expect("capabilities");
        assert!(defaults.contains(&Capability::Chown));
        assert!(!defaults.contains(&Capability::NetAdmin));

        // Add (prefix and case insensitive) and drop.
        let caps = resolve_capabilities(
            Some(&CriCapability {
                add_capabilities: vec![
                    "NET_ADMIN".to_string(),
                    "cap_sys_time".to_string(),
                ],
                drop_capabilities: vec!["CHOWN".to_string()],
                ..Default::default()
            }),
            false,
        )
        .expect("capabilities");
        assert!(caps.contains(&Capability::NetAdmin));
        assert!(caps.contains(&Capability::SysTime));
        assert!(!caps.contains(&Capability::Chown));

        // Drop ALL empties the set.
        let none = resolve_capabilities(
            Some(&CriCapability {
                drop_capabilities: vec!["ALL".to_string()],
                ..Default::default()
            }),
            false,
        )
        .expect("capabilities");
        assert!(none.is_empty());

        // Unknown capability is an error.
        assert!(
            resolve_capabilities(
                Some(&CriCapability {
                    add_capabilities: vec!["NOT_A_CAP".to_string()],
                    ..Default::default()
                }),
                false,
            )
            .is_err()
        );
    }

    #[test]
    fn capability_bit_matches_linux_numbers() {
        // Endpoints and the two caps hardened privileged pods strip
        // (CAP_SYS_MODULE=16, CAP_SYS_BOOT=22), whose presence in our
        // hardcoded ALL set broke privileged container creation.
        assert_eq!(capability_bit(Capability::Chown), 0);
        assert_eq!(capability_bit(Capability::SysModule), 16);
        assert_eq!(capability_bit(Capability::SysBoot), 22);
        assert_eq!(capability_bit(Capability::CheckpointRestore), 40);
    }

    #[test]
    fn build_tenant_spec_joins_sandbox_namespaces() {
        let sandbox_config = sandbox_config();
        let sandbox = SandboxContext {
            sandbox_id: "sandbox-1",
            init_pid: 4242,
            sandbox_config: &sandbox_config,
        };
        let spec =
            build_spec(&sandbox, &container_config()).expect("tenant spec");

        let namespaces = spec
            .linux()
            .as_ref()
            .expect("linux")
            .namespaces()
            .as_ref()
            .expect("namespaces");
        let net = namespaces
            .iter()
            .find(|ns| ns.typ() == LinuxNamespaceType::Network)
            .expect("network namespace");
        assert_eq!(net.path().as_deref(), Some(Path::new("/proc/4242/ns/net")));
        // Default PID mode (CONTAINER): a fresh, pathless PID namespace.
        let pid = namespaces
            .iter()
            .find(|ns| ns.typ() == LinuxNamespaceType::Pid)
            .expect("pid namespace");
        assert!(pid.path().is_none());
        // Mount namespace is always fresh.
        let mnt = namespaces
            .iter()
            .find(|ns| ns.typ() == LinuxNamespaceType::Mount)
            .expect("mount namespace");
        assert!(mnt.path().is_none());
    }

    #[test]
    fn build_tenant_spec_maps_security_context() {
        let sandbox_config = sandbox_config();
        let sandbox = SandboxContext {
            sandbox_id: "sandbox-1",
            init_pid: 4242,
            sandbox_config: &sandbox_config,
        };
        let mut config = container_config();
        config.linux = Some(LinuxContainerConfig {
            security_context: Some(LinuxContainerSecurityContext {
                run_as_user: Some(proto::cri::Int64Value { value: 1000 }),
                run_as_group: Some(proto::cri::Int64Value { value: 2000 }),
                readonly_rootfs: true,
                no_new_privs: true,
                ..Default::default()
            }),
            ..Default::default()
        });

        let spec = build_spec(&sandbox, &config).expect("tenant spec");

        let process = spec.process().as_ref().expect("process");
        assert_eq!(process.user().uid(), 1000);
        assert_eq!(process.user().gid(), 2000);
        assert_eq!(process.no_new_privileges(), Some(true));
        assert_eq!(spec.root().as_ref().expect("root").readonly(), Some(true));
    }

    #[test]
    fn build_tenant_spec_rejects_group_without_user() {
        let sandbox_config = sandbox_config();
        let sandbox = SandboxContext {
            sandbox_id: "sandbox-1",
            init_pid: 4242,
            sandbox_config: &sandbox_config,
        };
        let mut config = container_config();
        config.linux = Some(LinuxContainerConfig {
            security_context: Some(LinuxContainerSecurityContext {
                run_as_group: Some(proto::cri::Int64Value { value: 2000 }),
                ..Default::default()
            }),
            ..Default::default()
        });
        assert!(build_spec(&sandbox, &config).is_err());
    }

    #[test]
    fn cri_mount_maps_to_bind_mount() {
        // A plain readonly mount is mounted rw and remounted read-only
        // (top mount only) after create: rbind+ro would be recursive.
        let mount = cri_mount_to_oci(&proto::cri::Mount {
            container_path: "/data".to_string(),
            host_path: "/host/data".to_string(),
            readonly: true,
            ..Default::default()
        })
        .expect("mount");
        assert_eq!(mount.destination(), Path::new("/data"));
        assert_eq!(mount.source().as_deref(), Some(Path::new("/host/data")));
        let options = mount.options().as_ref().expect("options");
        assert!(options.contains(&"rw".to_string()));
        assert!(options.contains(&"rbind".to_string()));

        // Recursive readonly maps directly to rbind+ro.
        let rro = cri_mount_to_oci(&proto::cri::Mount {
            container_path: "/data".to_string(),
            host_path: "/host/data".to_string(),
            readonly: true,
            recursive_read_only: true,
            ..Default::default()
        })
        .expect("rro mount");
        assert!(
            rro.options().as_ref().expect("options").contains(&"ro".into())
        );

        // Recursive readonly requires readonly and private propagation.
        assert!(
            cri_mount_to_oci(&proto::cri::Mount {
                container_path: "/data".to_string(),
                host_path: "/host/data".to_string(),
                readonly: false,
                recursive_read_only: true,
                ..Default::default()
            })
            .is_err()
        );
        assert!(
            cri_mount_to_oci(&proto::cri::Mount {
                container_path: "/data".to_string(),
                host_path: "/host/data".to_string(),
                readonly: true,
                recursive_read_only: true,
                propagation: proto::cri::MountPropagation::
                    PropagationBidirectional as i32,
                ..Default::default()
            })
            .is_err()
        );

        assert!(cri_mount_to_oci(&proto::cri::Mount::default()).is_err());
    }

    #[test]
    fn build_tenant_spec_collects_nonrecursive_readonly_mounts() {
        let sandbox_config = sandbox_config();
        let sandbox = SandboxContext {
            sandbox_id: "sandbox-1",
            init_pid: 4242,
            sandbox_config: &sandbox_config,
        };
        let mut config = container_config();
        config.mounts = vec![
            proto::cri::Mount {
                container_path: "/ro".to_string(),
                host_path: "/host/ro".to_string(),
                readonly: true,
                ..Default::default()
            },
            proto::cri::Mount {
                container_path: "/rro".to_string(),
                host_path: "/host/rro".to_string(),
                readonly: true,
                recursive_read_only: true,
                ..Default::default()
            },
            proto::cri::Mount {
                container_path: "/rw".to_string(),
                host_path: "/host/rw".to_string(),
                ..Default::default()
            },
        ];
        let built = build_tenant_spec(
            &sandbox,
            &config,
            &image_exec_config(),
            &image_record(),
            Path::new("/nonexistent-rootfs"),
        )
        .expect("tenant spec");
        assert_eq!(built.nonrecursive_ro, vec!["/ro".to_string()]);
    }

    #[test]
    fn build_tenant_spec_maps_mount_propagation_to_rootfs_propagation() {
        let sandbox_config = sandbox_config();
        let sandbox = SandboxContext {
            sandbox_id: "sandbox-1",
            init_pid: 4242,
            sandbox_config: &sandbox_config,
        };

        let rootfs_propagation_for = |propagation: MountPropagation| {
            let mut config = container_config();
            config.mounts = vec![proto::cri::Mount {
                container_path: "/data".to_string(),
                host_path: "/host/data".to_string(),
                propagation: propagation as i32,
                ..Default::default()
            }];
            build_spec(&sandbox, &config)
                .expect("tenant spec")
                .linux()
                .as_ref()
                .expect("linux")
                .rootfs_propagation()
                .clone()
        };

        // youki only accepts the non-recursive names and applies MS_REC
        // itself; the `r`-prefixed forms make it reject the spec and the
        // container never starts.
        assert_eq!(
            rootfs_propagation_for(MountPropagation::PropagationBidirectional)
                .as_deref(),
            Some("shared")
        );
        assert_eq!(
            rootfs_propagation_for(
                MountPropagation::PropagationHostToContainer
            )
            .as_deref(),
            Some("slave")
        );
        // Private propagation leaves the rootfs at youki's default.
        assert_eq!(
            rootfs_propagation_for(MountPropagation::PropagationPrivate),
            None
        );

        // The per-mount option keeps the recursive form youki does accept
        // as a mount option.
        let mount = cri_mount_to_oci(&proto::cri::Mount {
            container_path: "/data".to_string(),
            host_path: "/host/data".to_string(),
            propagation: MountPropagation::PropagationBidirectional as i32,
            ..Default::default()
        })
        .expect("bidirectional mount");
        assert!(
            mount
                .options()
                .as_ref()
                .expect("options")
                .contains(&"rshared".to_string())
        );
    }

    #[test]
    fn build_tenant_spec_handles_bidirectional_mounts_outside_the_spec() {
        let sandbox_config = sandbox_config();
        let sandbox = SandboxContext {
            sandbox_id: "sandbox-1",
            init_pid: 4242,
            sandbox_config: &sandbox_config,
        };
        let mut config = container_config();
        config.mounts = vec![
            proto::cri::Mount {
                container_path: "/data".to_string(),
                host_path: "/host/shared".to_string(),
                propagation: MountPropagation::PropagationBidirectional as i32,
                ..Default::default()
            },
            proto::cri::Mount {
                container_path: "/slave".to_string(),
                host_path: "/host/slave".to_string(),
                propagation: MountPropagation::PropagationHostToContainer
                    as i32,
                ..Default::default()
            },
            proto::cri::Mount {
                container_path: "/private".to_string(),
                host_path: "/host/private".to_string(),
                propagation: MountPropagation::PropagationPrivate as i32,
                ..Default::default()
            },
        ];

        let built = build_tenant_spec(
            &sandbox,
            &config,
            &image_exec_config(),
            &image_record(),
            Path::new("/nonexistent-rootfs"),
        )
        .expect("tenant spec");

        // The BIDIRECTIONAL mount is bound by auraed, not youki, so it is
        // collected out-of-band with both paths...
        assert_eq!(
            built.bidirectional_mounts,
            vec![("/host/shared".to_string(), "/data".to_string())]
        );
        // ...and kept out of the OCI spec mounts, while the rslave and
        // rprivate mounts (no regression) remain in it.
        let oci_destinations: Vec<String> = built
            .spec
            .mounts()
            .as_ref()
            .expect("mounts")
            .iter()
            .map(|mount| mount.destination().display().to_string())
            .collect();
        assert!(!oci_destinations.contains(&"/data".to_string()));
        assert!(oci_destinations.contains(&"/slave".to_string()));
        assert!(oci_destinations.contains(&"/private".to_string()));
    }

    #[test]
    fn build_tenant_spec_rejects_recursive_readonly_bidirectional_mount() {
        let sandbox_config = sandbox_config();
        let sandbox = SandboxContext {
            sandbox_id: "sandbox-1",
            init_pid: 4242,
            sandbox_config: &sandbox_config,
        };
        let mut config = container_config();
        config.mounts = vec![proto::cri::Mount {
            container_path: "/data".to_string(),
            host_path: "/host/data".to_string(),
            propagation: MountPropagation::PropagationBidirectional as i32,
            readonly: true,
            recursive_read_only: true,
            ..Default::default()
        }];

        // A recursive readonly mount must be private; combining it with
        // bidirectional propagation is a rejected config even though the
        // volume is handled outside cri_mount_to_oci.
        assert!(
            build_tenant_spec(
                &sandbox,
                &config,
                &image_exec_config(),
                &image_record(),
                Path::new("/nonexistent-rootfs"),
            )
            .is_err()
        );
    }

    #[test]
    fn parse_mount_state_detects_mount_point_and_shared_flag() {
        let mountinfo = "\
22 28 0:21 / /proc rw,nosuid,nodev,noexec shared:14 - proc proc rw\n\
36 35 98:0 /d /host/shared rw,noatime shared:1 master:2 - ext4 /dev/sda rw\n\
40 35 98:0 /p /host/private rw,noatime - ext4 /dev/sda rw\n";

        // A mount point carrying a `shared:N` optional tag.
        assert_eq!(
            parse_mount_state(mountinfo, "/host/shared"),
            (true, true)
        );
        // A mount point without a `shared:` tag (private/slave).
        assert_eq!(
            parse_mount_state(mountinfo, "/host/private"),
            (true, false)
        );
        // A bare directory that is not a mount point at all.
        assert_eq!(
            parse_mount_state(mountinfo, "/host/not-a-mount"),
            (false, false)
        );
    }

    #[test]
    fn resolve_passwd_user_reads_rootfs_passwd() {
        let rootfs = std::env::temp_dir()
            .join(format!("aurae-passwd-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(rootfs.join("etc")).expect("etc dir");
        std::fs::write(
            rootfs.join("etc/passwd"),
            "root:x:0:0:root:/root:/bin/sh\n\
             nobody:x:65534:65534:nobody:/:/sbin/nologin\n",
        )
        .expect("write passwd");

        assert_eq!(
            resolve_passwd_user(&rootfs, "nobody"),
            Some((65534, 65534))
        );
        assert_eq!(resolve_passwd_user(&rootfs, "root"), Some((0, 0)));
        assert_eq!(resolve_passwd_user(&rootfs, "missing"), None);

        std::fs::remove_dir_all(&rootfs).expect("cleanup");
    }

    #[test]
    fn build_tenant_spec_resolves_run_as_username() {
        let rootfs = std::env::temp_dir()
            .join(format!("aurae-username-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(rootfs.join("etc")).expect("etc dir");
        std::fs::write(
            rootfs.join("etc/passwd"),
            "nobody:x:65534:65534:nobody:/:/sbin/nologin\n",
        )
        .expect("write passwd");

        let sandbox_config = sandbox_config();
        let sandbox = SandboxContext {
            sandbox_id: "sandbox-1",
            init_pid: 4242,
            sandbox_config: &sandbox_config,
        };
        let mut config = container_config();
        config.linux = Some(LinuxContainerConfig {
            security_context: Some(LinuxContainerSecurityContext {
                run_as_username: "nobody".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        });

        let built = build_tenant_spec(
            &sandbox,
            &config,
            &image_exec_config(),
            &image_record(),
            &rootfs,
        )
        .expect("tenant spec");
        let process = built.spec.process().as_ref().expect("process");
        assert_eq!(process.user().uid(), 65534);
        assert_eq!(process.user().gid(), 65534);

        // An unresolvable name must error per the CRI contract.
        config
            .linux
            .as_mut()
            .expect("linux")
            .security_context
            .as_mut()
            .expect("security context")
            .run_as_username = "missing".to_string();
        assert!(
            build_tenant_spec(
                &sandbox,
                &config,
                &image_exec_config(),
                &image_record(),
                &rootfs,
            )
            .is_err()
        );

        std::fs::remove_dir_all(&rootfs).expect("cleanup");
    }
}
