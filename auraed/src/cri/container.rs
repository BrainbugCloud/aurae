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
use libcontainer::syscall::syscall::SyscallType;
use nix::errno::Errno;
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
    ContainerConfig, ContainerState, ContainerStatus as CriContainerStatus,
    Container as CriContainer, MountPropagation, NamespaceMode,
    PodSandboxConfig,
};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::str::FromStr;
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
    /// CamelCase reason per the CRI contract: Completed, Error, Unknown.
    pub reason: String,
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
        let create_error = |error: String| RuntimeServiceError::ContainerError {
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

        images
            .unpack(image, &bundle.join("rootfs"))
            .await
            .map_err(|e| create_error(e.to_string()))?;
        let exec_config = images
            .read_exec_config(image)
            .await
            .map_err(|e| create_error(e.to_string()))?;

        let oci_spec =
            build_tenant_spec(&sandbox, &config, &exec_config, image.uid)
                .map_err(|e| create_error(e.to_string()))?;
        let config_json = serde_json::to_vec_pretty(&oci_spec)
            .map_err(|e| create_error(e.to_string()))?;
        std::fs::write(bundle.join("config.json"), config_json)
            .map_err(|e| create_error(e.to_string()))?;

        // Container stdout/stderr always go to a pipe: either pumped into
        // the kubelet's log file in CRI format, or drained and discarded.
        let log = log_sink(&sandbox, &config)
            .await
            .map_err(|e| create_error(e.to_string()))?;
        let (stdout_pump, stdout_fd) =
            LogSink::stdio_pipe().map_err(|e| create_error(e.to_string()))?;
        let (stderr_pump, stderr_fd) =
            LogSink::stdio_pipe().map_err(|e| create_error(e.to_string()))?;

        // register_spawn keeps the global SIGCHLD reaper from consuming
        // the init process's exit status before the waiter can record it.
        let (container, managed_pid) = pid_registry::register_spawn(
            || {
                ContainerBuilder::new(
                    container_id.clone(),
                    SyscallType::default(),
                )
                .with_stdout(stdout_fd)
                .with_stderr(stderr_fd)
                .with_root_path(pod_dir.clone())?
                .as_init(&bundle)
                .with_systemd(false)
                .build()
            },
            |container: &Container| container.pid(),
        )
        .map_err(|e| create_error(e.to_string()))?;

        if let Some(sink) = &log {
            sink.pump(stdout_pump, "stdout");
            sink.pump(stderr_pump, "stderr");
        } else {
            LogSink::drain(stdout_pump);
            LogSink::drain(stderr_pump);
        }

        let tenant = TenantContainer {
            spec: TenantSpec {
                id: container_id,
                sandbox_id: sandbox.sandbox_id.to_string(),
                config,
                image_id: image.id.clone(),
                created_at: Utc::now().timestamp_nanos_opt().unwrap_or_default(),
            },
            container,
            state: Arc::new(Mutex::new(TenantRuntimeState::default())),
            log,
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
        let recover_error = |error: String| RuntimeServiceError::ContainerError {
            container_id: record_file.display().to_string(),
            operation: "recover",
            error,
        };
        let contents =
            std::fs::read(record_file).map_err(|e| recover_error(e.to_string()))?;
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
        Ok(TenantContainer {
            spec: record.spec,
            container,
            state: Arc::new(Mutex::new(record.state)),
            log: None,
        })
    }

    pub fn id(&self) -> &str {
        &self.spec.id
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
        match self.container.status() {
            ContainerStatus::Creating | ContainerStatus::Created => {
                ContainerState::ContainerCreated
            }
            ContainerStatus::Running | ContainerStatus::Paused => {
                // The init process may already be reaped (exit recorded)
                // while the libcontainer state file still says running.
                if state.finished_at != 0 {
                    ContainerState::ContainerExited
                } else {
                    ContainerState::ContainerRunning
                }
            }
            ContainerStatus::Stopped => ContainerState::ContainerExited,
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
            log_path: self.spec.config.log_path.clone(),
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
        let persist_error = |error: String| RuntimeServiceError::ContainerError {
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

    /// Remove the container's on-disk footprint: record file and bundle.
    /// Best-effort; the libcontainer state dir is removed by `delete`.
    pub fn cleanup_dirs(&self) {
        if let Some(runtime) = crate::AURAED_RUNTIME.get() {
            let pod_dir = runtime.pods_dir().join(&self.spec.sandbox_id);
            let _ = std::fs::remove_file(record_path(&pod_dir, &self.spec.id));
            let _ = std::fs::remove_dir_all(tenant_bundle_dir(
                &runtime.bundles_dir(),
                &self.spec.sandbox_id,
                &self.spec.id,
            ));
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
    let _ = tokio::task::spawn_blocking(move || {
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
            state.reason = reason.to_string();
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

/// Build the OCI runtime spec for a tenant container: the kubelet's
/// `ContainerConfig` layered over the image's execution defaults, joining
/// the sandbox init container's network/IPC/UTS namespaces.
fn build_tenant_spec(
    sandbox: &SandboxContext<'_>,
    config: &ContainerConfig,
    image: &ImageExecConfig,
    image_uid: Option<i64>,
) -> std::result::Result<Spec, OciSpecError> {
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

    // uid/gid: the kubelet's security context wins, then the image's
    // numeric user, then root. (Resolving image user *names* requires
    // reading /etc/passwd from the rootfs; not supported yet.)
    let (uid, gid) = match security_context.and_then(|sc| sc.run_as_user) {
        Some(run_as_user) => {
            let uid = u32::try_from(run_as_user.value).map_err(|_| {
                OciSpecError::Other(format!(
                    "invalid run_as_user uid: {}",
                    run_as_user.value
                ))
            })?;
            let gid = match security_context.and_then(|sc| sc.run_as_group) {
                Some(run_as_group) => u32::try_from(run_as_group.value)
                    .map_err(|_| {
                        OciSpecError::Other(format!(
                            "invalid run_as_group gid: {}",
                            run_as_group.value
                        ))
                    })?,
                None => uid,
            };
            (uid, gid)
        }
        None => {
            if security_context.and_then(|sc| sc.run_as_group).is_some() {
                return Err(OciSpecError::Other(
                    "run_as_group requires run_as_user".to_string(),
                ));
            }
            let uid = image_uid
                .and_then(|uid| u32::try_from(uid).ok())
                .unwrap_or(0);
            (uid, uid)
        }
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
    let capability_set: std::collections::HashSet<Capability> =
        capabilities.into_iter().collect();

    let no_new_privs =
        security_context.map(|sc| sc.no_new_privs).unwrap_or(false);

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

    let readonly_rootfs =
        security_context.is_some_and(|sc| sc.readonly_rootfs);

    let mut mounts = default_tenant_mounts(privileged);
    for mount in &config.mounts {
        mounts.push(cri_mount_to_oci(mount)?);
    }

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

    let mut linux_builder = LinuxBuilder::default()
        .resources(resources)
        .namespaces(namespaces);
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
        linux_builder =
            linux_builder.masked_paths(masked_paths).readonly_paths(readonly_paths);
    }

    SpecBuilder::default()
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
        .build()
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
fn resolve_env(config: &ContainerConfig, image: &ImageExecConfig) -> Vec<String> {
    let mut merged: Vec<(String, String)> = Vec::new();
    let mut upsert = |key: &str, value: &str| {
        match merged.iter_mut().find(|(k, _)| k == key) {
            Some((_, existing)) => *existing = value.to_string(),
            None => merged.push((key.to_string(), value.to_string())),
        }
    };
    for entry in &image.env {
        if let Some((key, value)) = entry.split_once('=') {
            upsert(key, value);
        }
    }
    for entry in &config.envs {
        upsert(&entry.key, &entry.value);
    }
    if !merged.iter().any(|(k, _)| k == "PATH") {
        upsert(
            "PATH",
            "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        );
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
        let normalized =
            name.strip_prefix("CAP_").unwrap_or(name).to_uppercase();
        Capability::from_str(&normalized).map_err(|_| {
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
    [
        "/proc/bus",
        "/proc/fs",
        "/proc/irq",
        "/proc/sys",
        "/proc/sysrq-trigger",
    ]
    .map(String::from)
    .to_vec()
}

fn default_tenant_mounts(
    privileged: bool,
) -> Vec<OciMount> {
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
            .options(
                options.into_iter().map(String::from).collect::<Vec<_>>(),
            )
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
    let mut options = vec!["rbind".to_string()];
    options.push(
        match MountPropagation::try_from(mount.propagation).unwrap_or_default()
        {
            MountPropagation::PropagationHostToContainer => "rslave",
            MountPropagation::PropagationBidirectional => "rshared",
            MountPropagation::PropagationPrivate => "rprivate",
        }
        .to_string(),
    );
    options.push(if mount.readonly { "ro" } else { "rw" }.to_string());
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
            builder = builder.memory(
                LinuxMemoryBuilder::default()
                    .limit(resources.memory_limit_in_bytes)
                    .build()?,
            );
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

/// Wait (with polling, off the sandbox lock) until the runtime state
/// records an exit, up to `timeout`. Returns whether the exit was seen.
pub async fn await_exit(
    state: Arc<Mutex<TenantRuntimeState>>,
    timeout: std::time::Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if state.lock().unwrap_or_else(|e| e.into_inner()).finished_at != 0 {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

impl TenantContainer {
    /// Handle to the shared exit state, for waiting without holding the
    /// sandbox cache lock.
    pub fn state_handle(&self) -> Arc<Mutex<TenantRuntimeState>> {
        self.state.clone()
    }

    /// True if every field of the `ContainerFilter` matches (ANDed).
    pub fn matches_filter(
        &self,
        filter: &proto::cri::ContainerFilter,
    ) -> bool {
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
            user: String::new(),
        }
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
            KeyValue { key: "FOO".to_string(), value: "kubelet".to_string() },
            KeyValue { key: "BAR".to_string(), value: "new".to_string() },
        ];
        let env = resolve_env(&config, &image);
        assert!(env.contains(&"PATH=/image/bin".to_string()));
        assert!(env.contains(&"FOO=kubelet".to_string()));
        assert!(env.contains(&"BAR=new".to_string()));
        assert!(!env.iter().any(|e| e == "FOO=image"));
    }

    #[test]
    fn resolve_env_provides_default_path() {
        let env =
            resolve_env(&container_config(), &ImageExecConfig::default());
        assert!(env.iter().any(|e| e.starts_with("PATH=")));
    }

    #[test]
    fn resolve_capabilities_handles_add_drop_and_all() {
        // Default set unchanged without a capability config.
        let defaults =
            resolve_capabilities(None, false).expect("capabilities");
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
    fn build_tenant_spec_joins_sandbox_namespaces() {
        let sandbox_config = sandbox_config();
        let sandbox = SandboxContext {
            sandbox_id: "sandbox-1",
            init_pid: 4242,
            sandbox_config: &sandbox_config,
        };
        let spec = build_tenant_spec(
            &sandbox,
            &container_config(),
            &image_exec_config(),
            None,
        )
        .expect("tenant spec");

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
        assert_eq!(
            net.path().as_deref(),
            Some(Path::new("/proc/4242/ns/net"))
        );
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

        let spec = build_tenant_spec(
            &sandbox,
            &config,
            &image_exec_config(),
            None,
        )
        .expect("tenant spec");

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
        assert!(
            build_tenant_spec(
                &sandbox,
                &config,
                &image_exec_config(),
                None
            )
            .is_err()
        );
    }

    #[test]
    fn cri_mount_maps_to_bind_mount() {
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
        assert!(options.contains(&"ro".to_string()));
        assert!(options.contains(&"rbind".to_string()));

        assert!(cri_mount_to_oci(&proto::cri::Mount::default()).is_err());
    }
}
