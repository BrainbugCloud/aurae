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

use crate::cri::container::{
    SandboxContext, TenantContainer, cgroup_dir_of_pid,
};
use crate::cri::image_store::ImageStore;
use crate::cri::network;
use crate::cri::oci::AuraeOCIBuilder;
use crate::cri::sandbox::{Sandbox, SandboxSpec};
use crate::spawn_auraed_oci_to;
use bytes::Bytes;
use chrono::Utc;
use libcontainer::container::builder::ContainerBuilder;
use libcontainer::syscall::syscall::SyscallType;
use nix::sys::signal::Signal::{SIGKILL, SIGTERM};
use proto::cri::{
    AttachRequest, AttachResponse, CheckpointContainerRequest,
    CheckpointContainerResponse, ContainerAttributes, ContainerEventResponse,
    ContainerState, ContainerStats, ContainerStatsFilter,
    ContainerStatsRequest, ContainerStatsResponse, ContainerStatusRequest,
    ContainerStatusResponse, CpuUsage, CreateContainerRequest,
    CreateContainerResponse, ExecRequest, ExecResponse,
    ExecSyncRequest, ExecSyncResponse, FilesystemIdentifier, FilesystemUsage,
    GetEventsRequest, IoUsage, ListContainerStatsRequest,
    ListContainerStatsResponse, ListContainersRequest, ListContainersResponse,
    ListMetricDescriptorsRequest, ListMetricDescriptorsResponse,
    ListPodSandboxMetricsRequest, ListPodSandboxMetricsResponse,
    ListPodSandboxRequest, ListPodSandboxResponse, ListPodSandboxStatsRequest,
    ListPodSandboxStatsResponse, MemoryUsage, NamespaceMode, PodSandbox,
    PodSandboxConfig,
    PodSandboxFilter, PodSandboxState, PodSandboxStatsRequest,
    PodSandboxStatsResponse, PodSandboxStatusRequest, PodSandboxStatusResponse,
    PortForwardRequest, PortForwardResponse, RemoveContainerRequest,
    RemoveContainerResponse, RemovePodSandboxRequest, RemovePodSandboxResponse,
    ReopenContainerLogRequest, ReopenContainerLogResponse,
    RunPodSandboxRequest, RunPodSandboxResponse, RuntimeCondition,
    RuntimeConfigRequest, RuntimeConfigResponse, RuntimeStatus,
    StartContainerRequest, StartContainerResponse, StatusRequest,
    StatusResponse, StopContainerRequest, StopContainerResponse,
    StopPodSandboxRequest, StopPodSandboxResponse, StreamContainerStatsRequest,
    StreamContainerStatsResponse, StreamContainersRequest,
    StreamContainersResponse, StreamPodSandboxMetricsRequest,
    StreamPodSandboxMetricsResponse, StreamPodSandboxStatsRequest,
    StreamPodSandboxStatsResponse, StreamPodSandboxesRequest,
    StreamPodSandboxesResponse, SwapUsage, UInt64Value,
    UpdateContainerResourcesRequest, UpdateContainerResourcesResponse,
    UpdatePodSandboxResourcesRequest, UpdatePodSandboxResourcesResponse,
    UpdateRuntimeConfigRequest, UpdateRuntimeConfigResponse, VersionRequest,
    VersionResponse, runtime_service_server,
};
use std::path::Path;
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use tracing::{info, warn};
use uuid::Uuid;

use super::{
    AURAE_SELF_IDENTIFIER, error::RuntimeServiceError,
    sandbox_cache::SandboxCache,
};

// The version of the kubelet runtime API (not the runtime itself), per the
// CRI convention followed by containerd and CRI-O.
const KUBELET_RUNTIME_API_VERSION: &str = "0.1.0";
const RUNTIME_NAME: &str = "auraed";
const RUNTIME_API_VERSION: &str = "v1";

#[derive(Debug, Clone)]
pub struct RuntimeService {
    sandboxes: Arc<Mutex<SandboxCache>>,
    /// Shared with the [`crate::cri::image_service::ImageService`]: pulled
    /// images become container rootfs here.
    images: Arc<ImageStore>,
    /// Streaming token registry: `Exec`/`Attach`/`PortForward` register a
    /// request here and return its URL; the SPDY streaming server consumes
    /// the token when the client connects.
    streaming: Arc<super::streaming::Streaming>,
}

impl RuntimeService {
    pub fn new(images: Arc<ImageStore>) -> Self {
        // The kubelet expects a runtime to keep serving the sandboxes it
        // created before a restart, so rebuild the cache from disk.
        let mut cache = SandboxCache::default();
        if let Some(runtime) = crate::AURAED_RUNTIME.get() {
            rescan_sandboxes(&runtime.pods_dir(), &mut cache);
        }
        RuntimeService {
            sandboxes: Arc::new(Mutex::new(cache)),
            images,
            streaming: super::streaming::Streaming::new(),
        }
    }

    /// The streaming token registry, shared with the SPDY streaming server.
    pub(crate) fn streaming(&self) -> Arc<super::streaming::Streaming> {
        self.streaming.clone()
    }

    /// The sandbox cache, shared with the SPDY streaming server so it can
    /// resolve containers and pod network namespaces at connect time.
    pub(crate) fn sandbox_cache(&self) -> Arc<Mutex<SandboxCache>> {
        self.sandboxes.clone()
    }

    /// Poll a container's state (refreshing from disk) until it reports
    /// exited or `timeout` elapses. Returns whether the exit was seen.
    /// Never holds the sandbox lock across a sleep.
    async fn wait_container_exit(
        &self,
        container_id: &str,
        timeout: std::time::Duration,
    ) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            {
                let mut sandboxes = self.sandboxes.lock().await;
                let Ok(tenant) = sandboxes.get_tenant_mut(container_id) else {
                    return true; // removed concurrently: it is gone
                };
                tenant.refresh();
                if tenant.cri_state() == ContainerState::ContainerExited {
                    return true;
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }
}

/// Rebuild the sandbox cache from the pods directory. Unrecoverable
/// directories are skipped, never fatal: a broken pod dir must not take
/// down the daemon.
fn rescan_sandboxes(pods_dir: &Path, cache: &mut SandboxCache) {
    let Ok(entries) = std::fs::read_dir(pods_dir) else {
        return; // no pods directory yet, nothing to recover
    };
    for entry in entries.flatten() {
        let pod_dir = entry.path();
        if !pod_dir.is_dir() {
            continue;
        }
        match Sandbox::recover(&pod_dir) {
            Ok(sandbox) => {
                let sandbox_id = sandbox.id().to_string();
                info!(
                    "Recovered pod sandbox '{sandbox_id}' from {}",
                    pod_dir.display()
                );
                if let Err(e) = cache.add(sandbox_id, sandbox) {
                    warn!("Failed to cache recovered sandbox: {e}");
                }
            }
            Err(e) => warn!(
                "Skipping unrecoverable pod directory {}: {e}",
                pod_dir.display()
            ),
        }
    }
}

/// Spawn the nested-auraed init container for a new sandbox and assemble
/// the sandbox. On error the caller cleans up the on-disk remnants.
fn create_sandbox(
    sandbox_id: &str,
    config: PodSandboxConfig,
    runtime_handler: String,
) -> Result<Sandbox, RuntimeServiceError> {
    let create_error = |error: String| RuntimeServiceError::CreateError {
        sandbox_id: sandbox_id.to_string(),
        error,
    };

    let runtime = crate::AURAED_RUNTIME.get().ok_or_else(|| {
        create_error("auraed runtime not initialized".to_string())
    })?;
    let bundle_path = runtime.bundles_dir().join(sandbox_id);
    let pod_path = runtime.pods_dir().join(sandbox_id);

    let oci_spec = AuraeOCIBuilder::new()
        .overload_pod_sandbox_config(sandbox_id, config.clone())
        .build()
        .map_err(|e| create_error(e.to_string()))?;

    // Emit the OCI bundle with a nested auraed as the init process
    spawn_auraed_oci_to(bundle_path.clone(), oci_spec)
        .map_err(|e| create_error(e.to_string()))?;

    if let Some(dns_config) = &config.dns_config {
        super::write_resolv_conf(&bundle_path.join("rootfs"), dns_config)
            .map_err(|e| create_error(format!("writing resolv.conf: {e}")))?;
    }

    let mut init_container = ContainerBuilder::new(
        AURAE_SELF_IDENTIFIER.to_string(),
        SyscallType::default(),
    )
    .with_root_path(pod_path.clone())
    .map_err(|e| create_error(e.to_string()))?
    .as_init(bundle_path)
    .with_systemd(false)
    .build()
    .map_err(|e| create_error(e.to_string()))?;

    init_container.start().map_err(|e| create_error(e.to_string()))?;

    let sandbox = Sandbox::new(
        SandboxSpec {
            id: sandbox_id.to_string(),
            config,
            runtime_handler,
            created_at: Utc::now().timestamp_nanos_opt().unwrap_or_default(),
            pod_ip: None,
        },
        init_container,
    );
    // Persist for recovery across auraed restarts
    sandbox.save_spec(&pod_path)?;
    Ok(sandbox)
}

/// Whether the kubelet requested host networking (`NamespaceMode::NODE`)
/// for this sandbox.
fn is_host_network(config: &PodSandboxConfig) -> bool {
    config
        .linux
        .as_ref()
        .and_then(|linux| linux.security_context.as_ref())
        .and_then(|sc| sc.namespace_options.as_ref())
        .map(|options| options.network == NamespaceMode::Node as i32)
        .unwrap_or(false)
}

/// Attach a freshly created sandbox to the pod network: allocate an
/// address, wire up the veth pair, and start the host port proxies.
/// Host-network sandboxes just report the host's primary address.
async fn setup_pod_network(
    sandbox: &mut Sandbox,
    in_use: std::collections::HashSet<std::net::Ipv4Addr>,
) -> Result<(), RuntimeServiceError> {
    let sandbox_id = sandbox.id().to_string();
    let create_error = |error: String| RuntimeServiceError::CreateError {
        sandbox_id: sandbox_id.clone(),
        error,
    };

    if is_host_network(&sandbox.spec.config) {
        sandbox.spec.pod_ip = network::host_primary_ip().await;
        return Ok(());
    }

    let init_pid = sandbox
        .init
        .pid()
        .ok_or_else(|| create_error("sandbox init has no pid".to_string()))?
        .as_raw();
    let pod_ip = network::allocate_pod_ip(&sandbox_id, &in_use)
        .map_err(create_error)?;
    network::setup_sandbox_network(&sandbox_id, init_pid, pod_ip)
        .await
        .map_err(|e| create_error(format!("pod network: {e}")))?;
    sandbox.spec.pod_ip = Some(pod_ip);

    let proxies = network::spawn_host_port_proxies(
        &sandbox_id,
        pod_ip,
        &sandbox.spec.config.port_mappings,
    )
    .await;
    sandbox
        .port_proxies
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .extend(proxies);
    Ok(())
}

/// Best-effort removal of a sandbox's on-disk directories.
fn cleanup_sandbox_dirs(sandbox_id: &str) {
    if let Some(runtime) = crate::AURAED_RUNTIME.get() {
        let _ = std::fs::remove_dir_all(runtime.pods_dir().join(sandbox_id));
        let _ = std::fs::remove_dir_all(runtime.bundles_dir().join(sandbox_id));
    }
}

/// All `PodSandboxFilter` fields are ANDed; every label in the selector
/// must be present on the sandbox.
fn sandbox_matches_filter(
    item: &PodSandbox,
    filter: &PodSandboxFilter,
) -> bool {
    if !filter.id.is_empty() && item.id != filter.id {
        return false;
    }
    if let Some(state) = &filter.state
        && item.state != state.state
    {
        return false;
    }
    filter.label_selector.iter().all(|(k, v)| item.labels.get(k) == Some(v))
}

#[tonic::async_trait]
impl runtime_service_server::RuntimeService for RuntimeService {
    async fn version(
        &self,
        _request: Request<VersionRequest>,
    ) -> Result<Response<VersionResponse>, Status> {
        Ok(Response::new(VersionResponse {
            version: KUBELET_RUNTIME_API_VERSION.to_string(),
            runtime_name: RUNTIME_NAME.to_string(),
            runtime_version: env!("CARGO_PKG_VERSION").to_string(),
            runtime_api_version: RUNTIME_API_VERSION.to_string(),
        }))
    }

    /// Run a pod with the Aurae runtime daemon.
    async fn run_pod_sandbox(
        &self,
        request: Request<RunPodSandboxRequest>,
    ) -> Result<Response<RunPodSandboxResponse>, Status> {
        let r = request.into_inner();
        let config =
            r.config.ok_or(RuntimeServiceError::InvalidPodSandboxConfig {
                reason: "missing config".to_string(),
            })?;
        if config.windows.is_some() {
            return Err(RuntimeServiceError::InvalidPodSandboxConfig {
                reason: "Windows sandboxes are not supported".to_string(),
            }
            .into());
        }
        if config.metadata.is_none() {
            return Err(RuntimeServiceError::InvalidPodSandboxConfig {
                reason: "missing metadata".to_string(),
            }
            .into());
        }

        // The runtime id is generated: the kubelet-provided metadata (name,
        // uid, namespace, attempt) is not unique across k8s namespaces.
        let sandbox_id = Uuid::new_v4().simple().to_string();

        // TODO Switch on "KernelSpec" which is a field that we will add to the RunPodSandboxRequest message
        // TODO Switch on KernelSpec (if exists) and toggle between "VM Mode" and "Container Mode"
        // TODO Switch on "WASM" which is a field that we will add to the RunPodSandboxRequest
        // TODO We made the decision to create a "KernelSpec" *name structure that will be how we distinguish between VMs and Containers

        let mut sandboxes = self.sandboxes.lock().await;
        let mut sandbox =
            match create_sandbox(&sandbox_id, config, r.runtime_handler) {
                Ok(sandbox) => sandbox,
                Err(e) => {
                    cleanup_sandbox_dirs(&sandbox_id);
                    return Err(e.into());
                }
            };

        let in_use = sandboxes
            .list()
            .iter()
            .filter_map(|sandbox| sandbox.spec.pod_ip)
            .collect();
        if let Err(e) = setup_pod_network(&mut sandbox, in_use).await {
            let _ = sandbox.init.delete(true);
            network::teardown_sandbox_network(&sandbox_id).await;
            cleanup_sandbox_dirs(&sandbox_id);
            return Err(e.into());
        }
        // Persist again: the network attachment is part of the spec.
        if let Some(runtime) = crate::AURAED_RUNTIME.get() {
            sandbox.save_spec(&runtime.pods_dir().join(&sandbox_id))?;
        }
        sandboxes.add(sandbox_id.clone(), sandbox)?;

        Ok(Response::new(RunPodSandboxResponse { pod_sandbox_id: sandbox_id }))
    }

    async fn stop_pod_sandbox(
        &self,
        request: Request<StopPodSandboxRequest>,
    ) -> Result<Response<StopPodSandboxResponse>, Status> {
        let sandbox_id = request.into_inner().pod_sandbox_id;

        let mut sandboxes = self.sandboxes.lock().await;
        // Idempotent per the CRI contract: stopping an unknown or already
        // stopped sandbox must succeed.
        let Ok(sandbox) = sandboxes.get_mut(&sandbox_id) else {
            return Ok(Response::new(StopPodSandboxResponse {}));
        };
        sandbox.refresh();
        // Tenants live in sibling cgroups of the sandbox leaf, so killing
        // the init container's cgroup does not reach them: stop each
        // explicitly first, per the CRI contract that StopPodSandbox
        // terminates all running containers in the sandbox.
        for tenant in &mut sandbox.tenants {
            tenant.refresh();
            if tenant.cri_state() != ContainerState::ContainerExited
                && let Err(e) = tenant.kill(SIGKILL)
            {
                warn!("failed to stop tenant of sandbox '{sandbox_id}': {e}");
            }
        }
        sandbox.abort_port_proxies();
        if sandbox.init.can_kill() {
            // TODO: graceful stop (SIGTERM, then SIGKILL after a timeout)
            sandbox.init.kill(SIGKILL, true).map_err(|e| {
                RuntimeServiceError::KillError {
                    sandbox_id: sandbox_id.clone(),
                    error: e.to_string(),
                }
            })?;
        }
        network::teardown_sandbox_network(&sandbox_id).await;
        Ok(Response::new(StopPodSandboxResponse {}))
    }

    async fn remove_pod_sandbox(
        &self,
        request: Request<RemovePodSandboxRequest>,
    ) -> Result<Response<RemovePodSandboxResponse>, Status> {
        let sandbox_id = request.into_inner().pod_sandbox_id;
        let mut sandboxes = self.sandboxes.lock().await;
        // Idempotent per the CRI contract: removing an unknown sandbox must
        // succeed.
        let Ok(sandbox) = sandboxes.get_mut(&sandbox_id) else {
            return Ok(Response::new(RemovePodSandboxResponse {}));
        };
        sandbox.refresh();
        // Remove all tenant containers first, per the CRI contract that
        // removing a sandbox removes everything scheduled into it.
        for tenant in &mut sandbox.tenants {
            if let Err(e) = tenant.delete() {
                warn!("failed to remove tenant of sandbox '{sandbox_id}': {e}");
            }
            tenant.cleanup_dirs();
        }
        sandbox.tenants.clear();
        sandbox.abort_port_proxies();
        // Force removal per the CRI contract: delete kills a still-running
        // init container, then removes the container state and its cgroup.
        sandbox.init.delete(true).map_err(|e| {
            RuntimeServiceError::RemoveError {
                sandbox_id: sandbox_id.clone(),
                error: e.to_string(),
            }
        })?;
        network::teardown_sandbox_network(&sandbox_id).await;
        sandboxes.remove(&sandbox_id)?;
        cleanup_sandbox_dirs(&sandbox_id);
        Ok(Response::new(RemovePodSandboxResponse {}))
    }

    async fn pod_sandbox_status(
        &self,
        request: Request<PodSandboxStatusRequest>,
    ) -> Result<Response<PodSandboxStatusResponse>, Status> {
        let r = request.into_inner();
        let mut sandboxes = self.sandboxes.lock().await;
        let sandbox = sandboxes.get_mut(&r.pod_sandbox_id)?;
        sandbox.refresh();

        let info = if r.verbose {
            std::collections::HashMap::from([(
                "info".to_string(),
                serde_json::json!({
                    "pid": sandbox.init.pid().map(|pid| pid.as_raw()),
                    "initStatus": format!("{:?}", sandbox.init.status()),
                })
                .to_string(),
            )])
        } else {
            Default::default()
        };

        let containers_statuses = sandbox
            .tenants
            .iter_mut()
            .map(|tenant| {
                tenant.refresh();
                tenant.status()
            })
            .collect();
        Ok(Response::new(PodSandboxStatusResponse {
            status: Some(sandbox.status()),
            info,
            containers_statuses,
            timestamp: Utc::now().timestamp_nanos_opt().unwrap_or_default(),
        }))
    }

    async fn list_pod_sandbox(
        &self,
        request: Request<ListPodSandboxRequest>,
    ) -> Result<Response<ListPodSandboxResponse>, Status> {
        let filter = request.into_inner().filter;
        let mut sandboxes = self.sandboxes.lock().await;
        let items = sandboxes
            .list_mut()
            .into_iter()
            .map(|sandbox| {
                sandbox.refresh();
                sandbox.to_pod_sandbox()
            })
            .filter(|item| {
                filter.as_ref().is_none_or(|f| sandbox_matches_filter(item, f))
            })
            .collect();
        Ok(Response::new(ListPodSandboxResponse { items }))
    }

    type StreamPodSandboxesStream =
        ReceiverStream<Result<StreamPodSandboxesResponse, Status>>;

    async fn stream_pod_sandboxes(
        &self,
        _request: Request<StreamPodSandboxesRequest>,
    ) -> Result<Response<Self::StreamPodSandboxesStream>, Status> {
        Err(Status::unimplemented("StreamPodSandboxes is not implemented"))
    }

    async fn create_container(
        &self,
        request: Request<CreateContainerRequest>,
    ) -> Result<Response<CreateContainerResponse>, Status> {
        let r = request.into_inner();
        let config =
            r.config.ok_or(RuntimeServiceError::InvalidContainerConfig {
                reason: "missing config".to_string(),
            })?;
        if config.metadata.is_none() {
            return Err(RuntimeServiceError::InvalidContainerConfig {
                reason: "missing metadata".to_string(),
            }
            .into());
        }
        let image_ref = config
            .image
            .as_ref()
            .map(|spec| spec.image.clone())
            .filter(|image| !image.is_empty())
            .ok_or(RuntimeServiceError::InvalidContainerConfig {
                reason: "missing image reference".to_string(),
            })?;
        // The kubelet pulls before creating; an absent image is an error,
        // never an implicit pull.
        let image = self.images.resolve(&image_ref).await.ok_or_else(|| {
            Status::not_found(format!(
                "image '{image_ref}' is not present in the image store; \
                 pull it first"
            ))
        })?;

        let mut sandboxes = self.sandboxes.lock().await;
        let sandbox = sandboxes.get_mut(&r.pod_sandbox_id)?;
        sandbox.refresh();
        if sandbox.state() != PodSandboxState::SandboxReady {
            return Err(Status::failed_precondition(format!(
                "sandbox '{}' is not ready",
                r.pod_sandbox_id
            )));
        }
        let init_pid = sandbox.init.pid().ok_or_else(|| {
            Status::internal(format!(
                "sandbox '{}' has no init pid",
                r.pod_sandbox_id
            ))
        })?;

        let tenant = TenantContainer::create(
            SandboxContext {
                sandbox_id: &sandbox.spec.id.clone(),
                init_pid: init_pid.as_raw(),
                sandbox_config: &sandbox.spec.config.clone(),
            },
            config,
            &image,
            &self.images,
        )
        .await?;
        let container_id = tenant.id().to_string();
        sandbox.tenants.push(tenant);
        Ok(Response::new(CreateContainerResponse { container_id }))
    }

    async fn start_container(
        &self,
        request: Request<StartContainerRequest>,
    ) -> Result<Response<StartContainerResponse>, Status> {
        let container_id = request.into_inner().container_id;
        let mut sandboxes = self.sandboxes.lock().await;
        let tenant = sandboxes.get_tenant_mut(&container_id)?;
        tenant.refresh();
        if tenant.cri_state() != ContainerState::ContainerCreated {
            return Err(Status::failed_precondition(format!(
                "container '{container_id}' is not in created state"
            )));
        }
        let pod_dir = crate::AURAED_RUNTIME
            .get()
            .map(|runtime| runtime.pods_dir().join(&tenant.spec.sandbox_id))
            .ok_or_else(|| {
                Status::internal("auraed runtime not initialized")
            })?;
        tenant.start(&pod_dir)?;
        Ok(Response::new(StartContainerResponse {}))
    }

    async fn stop_container(
        &self,
        request: Request<StopContainerRequest>,
    ) -> Result<Response<StopContainerResponse>, Status> {
        let r = request.into_inner();
        let graceful = r.timeout > 0;
        {
            let mut sandboxes = self.sandboxes.lock().await;
            // Idempotent per the CRI contract: stopping an unknown or
            // already-stopped container must succeed; a created-but-never-
            // started container is killed outright.
            let Ok(tenant) = sandboxes.get_tenant_mut(&r.container_id) else {
                return Ok(Response::new(StopContainerResponse {}));
            };
            tenant.refresh();
            if tenant.cri_state() == ContainerState::ContainerExited {
                return Ok(Response::new(StopContainerResponse {}));
            }
            tenant.kill(if graceful { SIGTERM } else { SIGKILL })?;
        }
        if graceful {
            let timeout =
                std::time::Duration::from_secs(r.timeout.unsigned_abs());
            if self.wait_container_exit(&r.container_id, timeout).await {
                return Ok(Response::new(StopContainerResponse {}));
            }
            let mut sandboxes = self.sandboxes.lock().await;
            if let Ok(tenant) = sandboxes.get_tenant_mut(&r.container_id) {
                tenant.kill(SIGKILL)?;
            }
        }
        // Bounded wait for the SIGKILL to land so the container is
        // actually stopped when the call returns.
        let _ = self
            .wait_container_exit(
                &r.container_id,
                std::time::Duration::from_secs(10),
            )
            .await;
        Ok(Response::new(StopContainerResponse {}))
    }

    async fn remove_container(
        &self,
        request: Request<RemoveContainerRequest>,
    ) -> Result<Response<RemoveContainerResponse>, Status> {
        let container_id = request.into_inner().container_id;
        let mut sandboxes = self.sandboxes.lock().await;
        // Idempotent per the CRI contract: removing an unknown container
        // must succeed.
        let Ok(tenant) = sandboxes.get_tenant_mut(&container_id) else {
            return Ok(Response::new(RemoveContainerResponse {}));
        };
        tenant.refresh();
        // Force removal per the CRI contract: a running container is
        // killed, then its state, cgroup, and bundle are removed.
        tenant.delete()?;
        tenant.cleanup_dirs();
        let sandbox_id = tenant.spec.sandbox_id.clone();
        let sandbox = sandboxes.get_mut(&sandbox_id)?;
        sandbox.tenants.retain(|tenant| tenant.id() != container_id);
        Ok(Response::new(RemoveContainerResponse {}))
    }

    async fn list_containers(
        &self,
        request: Request<ListContainersRequest>,
    ) -> Result<Response<ListContainersResponse>, Status> {
        let filter = request.into_inner().filter;
        let mut sandboxes = self.sandboxes.lock().await;
        let containers = sandboxes
            .list_tenants_mut()
            .into_iter()
            .map(|tenant| {
                tenant.refresh();
                &*tenant
            })
            .filter(|tenant| {
                filter.as_ref().is_none_or(|f| tenant.matches_filter(f))
            })
            .map(|tenant| tenant.to_cri_container())
            .collect();
        Ok(Response::new(ListContainersResponse { containers }))
    }

    type StreamContainersStream =
        ReceiverStream<Result<StreamContainersResponse, Status>>;

    async fn stream_containers(
        &self,
        _request: Request<StreamContainersRequest>,
    ) -> Result<Response<Self::StreamContainersStream>, Status> {
        Err(Status::unimplemented("StreamContainers is not implemented"))
    }

    async fn container_status(
        &self,
        request: Request<ContainerStatusRequest>,
    ) -> Result<Response<ContainerStatusResponse>, Status> {
        let r = request.into_inner();
        let mut sandboxes = self.sandboxes.lock().await;
        let tenant = sandboxes.get_tenant_mut(&r.container_id)?;
        tenant.refresh();
        let verbose = r.verbose;
        let status = tenant.status();
        let info = if verbose {
            std::collections::HashMap::from([(
                "info".to_string(),
                serde_json::json!({
                    "pid": tenant.container.pid().map(|p| p.as_raw()),
                    "status": format!("{:?}", tenant.container.status()),
                    "runtimeState": format!("{:?}", tenant.runtime_state()),
                })
                .to_string(),
            )])
        } else {
            Default::default()
        };
        Ok(Response::new(ContainerStatusResponse {
            status: Some(status),
            info,
        }))
    }

    async fn update_container_resources(
        &self,
        _request: Request<UpdateContainerResourcesRequest>,
    ) -> Result<Response<UpdateContainerResourcesResponse>, Status> {
        Err(Status::unimplemented(
            "UpdateContainerResources is not implemented",
        ))
    }

    async fn reopen_container_log(
        &self,
        request: Request<ReopenContainerLogRequest>,
    ) -> Result<Response<ReopenContainerLogResponse>, Status> {
        let r = request.into_inner();
        let mut sandboxes = self.sandboxes.lock().await;
        let tenant = sandboxes.get_tenant_mut(&r.container_id)?;
        tenant.reopen_log().await?;
        Ok(Response::new(ReopenContainerLogResponse {}))
    }

    async fn exec_sync(
        &self,
        request: Request<ExecSyncRequest>,
    ) -> Result<Response<ExecSyncResponse>, Status> {
        let r = request.into_inner();
        if r.cmd.is_empty() {
            return Err(Status::invalid_argument("command is empty"));
        }

        // Resolve everything under the lock, then run the exec without
        // it: an exec can legitimately take up to its full CRI timeout.
        let (pod_dir, bundle_dir) = {
            let mut sandboxes = self.sandboxes.lock().await;
            let tenant = sandboxes.get_tenant_mut(&r.container_id)?;
            tenant.refresh();
            if tenant.cri_state() != ContainerState::ContainerRunning {
                return Err(Status::failed_precondition(format!(
                    "container '{}' is not running",
                    r.container_id
                )));
            }
            let runtime = crate::AURAED_RUNTIME.get().ok_or_else(|| {
                Status::internal("auraed runtime not initialized")
            })?;
            (
                runtime.pods_dir().join(&tenant.spec.sandbox_id),
                tenant.bundle_dir().ok_or_else(|| {
                    Status::internal("auraed runtime not initialized")
                })?,
            )
        };

        // The CRI timeout is in seconds; 0 means no timeout.
        let timeout = (r.timeout > 0).then(|| {
            std::time::Duration::from_secs(r.timeout.unsigned_abs())
        });
        let result = crate::cri::container::tenant_exec(
            r.container_id.clone(),
            pod_dir,
            bundle_dir,
            r.cmd,
            timeout,
        )
        .await
        .map_err(Status::internal)?;

        if result.timed_out {
            return Err(Status::deadline_exceeded(format!(
                "exec in container '{}' timed out after {}s",
                r.container_id, r.timeout
            )));
        }
        Ok(Response::new(ExecSyncResponse {
            stdout: Bytes::from(result.stdout),
            stderr: Bytes::from(result.stderr),
            exit_code: result.exit_code,
        }))
    }

    async fn exec(
        &self,
        request: Request<ExecRequest>,
    ) -> Result<Response<ExecResponse>, Status> {
        let r = request.into_inner();
        if r.cmd.is_empty() {
            return Err(Status::invalid_argument("command is empty"));
        }
        // The container must exist and be running; the streaming server
        // re-checks at connect time, but failing early gives the kubelet a
        // proper gRPC error instead of a dead URL.
        {
            let mut sandboxes = self.sandboxes.lock().await;
            let tenant = sandboxes.get_tenant_mut(&r.container_id)?;
            tenant.refresh();
            if tenant.cri_state() != ContainerState::ContainerRunning {
                return Err(Status::failed_precondition(format!(
                    "container '{}' is not running",
                    r.container_id
                )));
            }
        }
        let spec = super::streaming::StreamSpec::Exec {
            container_id: r.container_id,
            cmd: r.cmd,
            tty: r.tty,
            stdin: r.stdin,
            stdout: r.stdout,
            stderr: r.stderr,
        };
        let url = self.streaming.register("exec", spec).ok_or_else(|| {
            Status::unavailable("streaming server is not available")
        })?;
        Ok(Response::new(ExecResponse { url }))
    }

    async fn attach(
        &self,
        request: Request<AttachRequest>,
    ) -> Result<Response<AttachResponse>, Status> {
        let r = request.into_inner();
        {
            let mut sandboxes = self.sandboxes.lock().await;
            let tenant = sandboxes.get_tenant_mut(&r.container_id)?;
            tenant.refresh();
            if tenant.cri_state() != ContainerState::ContainerRunning {
                return Err(Status::failed_precondition(format!(
                    "container '{}' is not running",
                    r.container_id
                )));
            }
        }
        let spec = super::streaming::StreamSpec::Attach {
            container_id: r.container_id,
            tty: r.tty,
            stdin: r.stdin,
            stdout: r.stdout,
            stderr: r.stderr,
        };
        let url = self.streaming.register("attach", spec).ok_or_else(|| {
            Status::unavailable("streaming server is not available")
        })?;
        Ok(Response::new(AttachResponse { url }))
    }

    async fn port_forward(
        &self,
        request: Request<PortForwardRequest>,
    ) -> Result<Response<PortForwardResponse>, Status> {
        let r = request.into_inner();
        {
            let mut sandboxes = self.sandboxes.lock().await;
            let _ = sandboxes.get_mut(&r.pod_sandbox_id)?;
        }
        let spec = super::streaming::StreamSpec::PortForward {
            pod_sandbox_id: r.pod_sandbox_id,
        };
        let url =
            self.streaming.register("portforward", spec).ok_or_else(|| {
                Status::unavailable("streaming server is not available")
            })?;
        Ok(Response::new(PortForwardResponse { url }))
    }

    async fn container_stats(
        &self,
        request: Request<ContainerStatsRequest>,
    ) -> Result<Response<ContainerStatsResponse>, Status> {
        let r = request.into_inner();
        let mut sandboxes = self.sandboxes.lock().await;
        let tenant = sandboxes.get_tenant_mut(&r.container_id)?;
        Ok(Response::new(ContainerStatsResponse {
            stats: Some(tenant_stats(tenant)),
        }))
    }

    async fn list_container_stats(
        &self,
        request: Request<ListContainerStatsRequest>,
    ) -> Result<Response<ListContainerStatsResponse>, Status> {
        let filter = request.into_inner().filter;
        let mut sandboxes = self.sandboxes.lock().await;
        let stats = sandboxes
            .list_tenants_mut()
            .into_iter()
            .filter(|tenant| {
                filter.as_ref().is_none_or(|f| stats_filter_matches(tenant, f))
            })
            .map(tenant_stats)
            .collect();
        Ok(Response::new(ListContainerStatsResponse { stats }))
    }

    type StreamContainerStatsStream =
        ReceiverStream<Result<StreamContainerStatsResponse, Status>>;

    async fn stream_container_stats(
        &self,
        _request: Request<StreamContainerStatsRequest>,
    ) -> Result<Response<Self::StreamContainerStatsStream>, Status> {
        Err(Status::unimplemented("StreamContainerStats is not implemented"))
    }

    async fn pod_sandbox_stats(
        &self,
        _request: Request<PodSandboxStatsRequest>,
    ) -> Result<Response<PodSandboxStatsResponse>, Status> {
        Err(Status::unimplemented("PodSandboxStats is not implemented"))
    }

    async fn list_pod_sandbox_stats(
        &self,
        _request: Request<ListPodSandboxStatsRequest>,
    ) -> Result<Response<ListPodSandboxStatsResponse>, Status> {
        Err(Status::unimplemented("ListPodSandboxStats is not implemented"))
    }

    type StreamPodSandboxStatsStream =
        ReceiverStream<Result<StreamPodSandboxStatsResponse, Status>>;

    async fn stream_pod_sandbox_stats(
        &self,
        _request: Request<StreamPodSandboxStatsRequest>,
    ) -> Result<Response<Self::StreamPodSandboxStatsStream>, Status> {
        Err(Status::unimplemented("StreamPodSandboxStats is not implemented"))
    }

    async fn update_runtime_config(
        &self,
        request: Request<UpdateRuntimeConfigRequest>,
    ) -> Result<Response<UpdateRuntimeConfigResponse>, Status> {
        // Acknowledge the kubelet's runtime configuration. auraed does not
        // manage pod networking yet, so the pod CIDR is recorded but unused.
        if let Some(pod_cidr) = request
            .into_inner()
            .runtime_config
            .and_then(|c| c.network_config)
            .map(|n| n.pod_cidr)
            .filter(|cidr| !cidr.is_empty())
        {
            info!("UpdateRuntimeConfig: pod CIDR {pod_cidr}");
        }
        Ok(Response::new(UpdateRuntimeConfigResponse {}))
    }

    async fn status(
        &self,
        request: Request<StatusRequest>,
    ) -> Result<Response<StatusResponse>, Status> {
        let conditions = vec![
            RuntimeCondition {
                r#type: "RuntimeReady".to_string(),
                status: true,
                ..Default::default()
            },
            // Pod networking is host-managed for now; report ready so the
            // kubelet does not hold the node NotReady on a missing CNI.
            RuntimeCondition {
                r#type: "NetworkReady".to_string(),
                status: true,
                ..Default::default()
            },
        ];

        let info = if request.into_inner().verbose {
            std::collections::HashMap::from([(
                "config".to_string(),
                serde_json::json!({
                    "runtimeName": RUNTIME_NAME,
                    "runtimeVersion": env!("CARGO_PKG_VERSION"),
                })
                .to_string(),
            )])
        } else {
            Default::default()
        };

        // Feature declaration for the default (unnamed) runtime handler:
        // recursive readonly mounts are implemented (rbind+ro is applied
        // recursively via mount_setattr).
        let runtime_handlers = vec![proto::cri::RuntimeHandler {
            name: String::new(),
            features: Some(proto::cri::RuntimeHandlerFeatures {
                recursive_read_only_mounts: true,
                user_namespaces: false,
            }),
        }];

        Ok(Response::new(StatusResponse {
            status: Some(RuntimeStatus { conditions }),
            info,
            runtime_handlers,
            ..Default::default()
        }))
    }

    async fn checkpoint_container(
        &self,
        _request: Request<CheckpointContainerRequest>,
    ) -> Result<Response<CheckpointContainerResponse>, Status> {
        Err(Status::unimplemented("CheckpointContainer is not implemented"))
    }

    type GetContainerEventsStream =
        ReceiverStream<Result<ContainerEventResponse, Status>>;

    async fn get_container_events(
        &self,
        _request: Request<GetEventsRequest>,
    ) -> Result<Response<Self::GetContainerEventsStream>, Status> {
        Err(Status::unimplemented("GetContainerEvents is not implemented"))
    }

    async fn list_metric_descriptors(
        &self,
        _request: Request<ListMetricDescriptorsRequest>,
    ) -> Result<Response<ListMetricDescriptorsResponse>, Status> {
        Err(Status::unimplemented("ListMetricDescriptors is not implemented"))
    }

    async fn list_pod_sandbox_metrics(
        &self,
        _request: Request<ListPodSandboxMetricsRequest>,
    ) -> Result<Response<ListPodSandboxMetricsResponse>, Status> {
        Err(Status::unimplemented("ListPodSandboxMetrics is not implemented"))
    }

    type StreamPodSandboxMetricsStream =
        ReceiverStream<Result<StreamPodSandboxMetricsResponse, Status>>;

    async fn stream_pod_sandbox_metrics(
        &self,
        _request: Request<StreamPodSandboxMetricsRequest>,
    ) -> Result<Response<Self::StreamPodSandboxMetricsStream>, Status> {
        Err(Status::unimplemented("StreamPodSandboxMetrics is not implemented"))
    }

    async fn runtime_config(
        &self,
        _request: Request<RuntimeConfigRequest>,
    ) -> Result<Response<RuntimeConfigResponse>, Status> {
        Err(Status::unimplemented("RuntimeConfig is not implemented"))
    }

    async fn update_pod_sandbox_resources(
        &self,
        _request: Request<UpdatePodSandboxResourcesRequest>,
    ) -> Result<Response<UpdatePodSandboxResourcesResponse>, Status> {
        Err(Status::unimplemented(
            "UpdatePodSandboxResources is not implemented",
        ))
    }
}

/// Build the CRI stats message for one tenant container. Cgroup accounting
/// is read from the container init process's cgroup v2 directory; a stopped
/// container reports zeros (the stats RPCs must always succeed).
fn tenant_stats(tenant: &mut TenantContainer) -> ContainerStats {
    tenant.refresh();
    let timestamp = Utc::now().timestamp_nanos_opt().unwrap_or_default();
    let cgroup =
        tenant.container.pid().and_then(|pid| cgroup_dir_of_pid(pid.as_raw()));
    let (cpu, memory, swap, io) =
        read_cgroup_stats(cgroup.as_deref(), timestamp);
    ContainerStats {
        attributes: Some(ContainerAttributes {
            id: tenant.spec.id.clone(),
            metadata: tenant.spec.config.metadata.clone(),
            labels: tenant.spec.config.labels.clone(),
            annotations: tenant.spec.config.annotations.clone(),
        }),
        cpu: Some(cpu),
        memory: Some(memory),
        writable_layer: Some(writable_layer_usage(
            tenant.bundle_rootfs().as_deref(),
            timestamp,
        )),
        swap: Some(swap),
        io: Some(io),
    }
}

/// True if every field of the `ContainerStatsFilter` matches (ANDed).
fn stats_filter_matches(
    tenant: &TenantContainer,
    filter: &ContainerStatsFilter,
) -> bool {
    if !filter.id.is_empty() && tenant.spec.id != filter.id {
        return false;
    }
    if !filter.pod_sandbox_id.is_empty()
        && tenant.spec.sandbox_id != filter.pod_sandbox_id
    {
        return false;
    }
    filter
        .label_selector
        .iter()
        .all(|(k, v)| tenant.spec.config.labels.get(k) == Some(v))
}

/// Read cgroup v2 accounting into the CRI usage messages. Missing files
/// (no cgroup, stopped container, missing controllers) read as zeros.
fn read_cgroup_stats(
    cgroup: Option<&Path>,
    timestamp: i64,
) -> (CpuUsage, MemoryUsage, SwapUsage, IoUsage) {
    let read_u64 = |name: &str| -> Option<u64> {
        std::fs::read_to_string(cgroup?.join(name))
            .ok()?
            .trim()
            .parse::<u64>()
            .ok()
    };
    // A `<key> <value>` line out of a flat keyed file (cpu.stat,
    // memory.stat).
    let read_stat = |name: &str, key: &str| -> Option<u64> {
        let contents = std::fs::read_to_string(cgroup?.join(name)).ok()?;
        contents.lines().find_map(|line| {
            line.strip_prefix(key)?.strip_prefix(' ')?.trim().parse().ok()
        })
    };
    let value = |value: u64| Some(UInt64Value { value });

    let usage_usec = read_stat("cpu.stat", "usage_usec").unwrap_or(0);
    let usage_bytes = read_u64("memory.current").unwrap_or(0);
    let inactive_file = read_stat("memory.stat", "inactive_file").unwrap_or(0);
    (
        CpuUsage {
            timestamp,
            usage_core_nano_seconds: value(usage_usec.saturating_mul(1000)),
            // Computing an instantaneous rate needs a previous sample;
            // the kubelet derives it from usage_core_nano_seconds deltas.
            usage_nano_cores: value(0),
            psi: None,
        },
        MemoryUsage {
            timestamp,
            working_set_bytes: value(usage_bytes.saturating_sub(inactive_file)),
            available_bytes: value(0),
            usage_bytes: value(usage_bytes),
            rss_bytes: value(read_stat("memory.stat", "anon").unwrap_or(0)),
            page_faults: value(
                read_stat("memory.stat", "pgfault").unwrap_or(0),
            ),
            major_page_faults: value(
                read_stat("memory.stat", "pgmajfault").unwrap_or(0),
            ),
            psi: None,
        },
        SwapUsage {
            timestamp,
            swap_available_bytes: value(0),
            swap_usage_bytes: value(
                read_u64("memory.swap.current").unwrap_or(0),
            ),
        },
        IoUsage { timestamp, psi: None },
    )
}

/// Disk usage of a tenant container's writable layer (its bundle rootfs).
fn writable_layer_usage(
    rootfs: Option<&Path>,
    timestamp: i64,
) -> FilesystemUsage {
    let mut used_bytes = 0u64;
    let mut inodes_used = 0u64;
    if let Some(rootfs) = rootfs {
        walk_dir(rootfs, &mut |metadata| {
            inodes_used += 1;
            if metadata.is_file() {
                used_bytes = used_bytes.saturating_add(metadata.len());
            }
        });
    }
    FilesystemUsage {
        timestamp,
        fs_id: Some(FilesystemIdentifier {
            mountpoint: rootfs
                .map(|path| path.display().to_string())
                .unwrap_or_default(),
        }),
        used_bytes: Some(UInt64Value { value: used_bytes }),
        inodes_used: Some(UInt64Value { value: inodes_used }),
    }
}

/// Recursively walk a directory, calling `visit` with each entry's
/// metadata. Symlinks are not followed.
fn walk_dir(path: &Path, visit: &mut dyn FnMut(std::fs::Metadata)) {
    let Ok(entries) = std::fs::read_dir(path) else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(metadata) = entry.metadata() else {
            continue;
        };
        if metadata.is_dir() {
            walk_dir(&entry.path(), visit);
        }
        visit(metadata);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::cri::{DnsConfig, PodSandboxState, PodSandboxStateValue};

    fn pod_sandbox(
        id: &str,
        state: PodSandboxState,
        labels: &[(&str, &str)],
    ) -> PodSandbox {
        PodSandbox {
            id: id.to_string(),
            state: state as i32,
            labels: labels
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn sandbox_filter_fields_are_anded() {
        let item = pod_sandbox(
            "sandbox-1",
            PodSandboxState::SandboxReady,
            &[("app", "nginx"), ("tier", "web")],
        );

        // Empty filter matches everything
        assert!(sandbox_matches_filter(&item, &PodSandboxFilter::default()));

        // Matching id, state, and label subset
        assert!(sandbox_matches_filter(
            &item,
            &PodSandboxFilter {
                id: "sandbox-1".to_string(),
                state: Some(PodSandboxStateValue {
                    state: PodSandboxState::SandboxReady as i32,
                }),
                label_selector: std::collections::HashMap::from([(
                    "app".to_string(),
                    "nginx".to_string(),
                )]),
            }
        ));

        // Wrong id
        assert!(!sandbox_matches_filter(
            &item,
            &PodSandboxFilter { id: "other".to_string(), ..Default::default() }
        ));

        // Wrong state
        assert!(!sandbox_matches_filter(
            &item,
            &PodSandboxFilter {
                state: Some(PodSandboxStateValue {
                    state: PodSandboxState::SandboxNotready as i32,
                }),
                ..Default::default()
            }
        ));

        // Label present with different value
        assert!(!sandbox_matches_filter(
            &item,
            &PodSandboxFilter {
                label_selector: std::collections::HashMap::from([(
                    "app".to_string(),
                    "redis".to_string(),
                )]),
                ..Default::default()
            }
        ));
    }

    #[test]
    fn write_resolv_conf_renders_kubelet_dns_config() {
        let rootfs = std::env::temp_dir()
            .join(format!("aurae-resolv-{}", Uuid::new_v4()));

        crate::cri::write_resolv_conf(
            &rootfs,
            &DnsConfig {
                servers: vec!["10.96.0.10".to_string()],
                searches: vec![
                    "default.svc.cluster.local".to_string(),
                    "svc.cluster.local".to_string(),
                ],
                options: vec!["ndots:5".to_string()],
            },
        )
        .expect("writing resolv.conf");

        let contents =
            std::fs::read_to_string(rootfs.join("etc/resolv.conf"))
                .expect("reading resolv.conf");
        assert_eq!(
            contents,
            "nameserver 10.96.0.10\n\
             search default.svc.cluster.local svc.cluster.local\n\
             options ndots:5\n"
        );

        std::fs::remove_dir_all(&rootfs).expect("removing test bundle");
    }
}
