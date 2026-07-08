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

#[allow(unused_imports)]
use crate::cri::oci::AuraeOCIBuilder;
use crate::cri::sandbox::SandboxBuilder;
use crate::spawn_auraed_oci_to;
use chrono::Utc;
use libcontainer;
use libcontainer::container::builder::ContainerBuilder;
use libcontainer::syscall::syscall::SyscallType;
use nix::sys::signal::Signal::SIGKILL;
use proto::cri::{
    AttachRequest, AttachResponse, CheckpointContainerRequest,
    CheckpointContainerResponse, ContainerEventResponse, ContainerStatsRequest,
    ContainerStatsResponse, ContainerStatusRequest, ContainerStatusResponse,
    CreateContainerRequest, CreateContainerResponse, ExecRequest, ExecResponse,
    ExecSyncRequest, ExecSyncResponse, GetEventsRequest,
    ListContainerStatsRequest, ListContainerStatsResponse,
    ListContainersRequest, ListContainersResponse,
    ListMetricDescriptorsRequest, ListMetricDescriptorsResponse,
    ListPodSandboxMetricsRequest, ListPodSandboxMetricsResponse,
    ListPodSandboxRequest, ListPodSandboxResponse, ListPodSandboxStatsRequest,
    ListPodSandboxStatsResponse, PodSandbox, PodSandboxStatsRequest,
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
    StreamPodSandboxesResponse, UpdateContainerResourcesRequest,
    UpdateContainerResourcesResponse, UpdatePodSandboxResourcesRequest,
    UpdatePodSandboxResourcesResponse, UpdateRuntimeConfigRequest,
    UpdateRuntimeConfigResponse, VersionRequest, VersionResponse,
    runtime_service_server,
};
use std::sync::Arc;
use tokio::sync::Mutex;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use tracing::info;

use super::{error::RuntimeServiceError, sandbox_cache::SandboxCache};

// The string to refer to the nested runtime spaces for recursive Auraed environments.
const AURAE_SELF_IDENTIFIER: &str = "_aurae";

// The version of the kubelet runtime API (not the runtime itself), per the
// CRI convention followed by containerd and CRI-O.
const KUBELET_RUNTIME_API_VERSION: &str = "0.1.0";
const RUNTIME_NAME: &str = "auraed";
const RUNTIME_API_VERSION: &str = "v1";

#[derive(Debug, Clone)]
pub struct RuntimeService {
    sandboxes: Arc<Mutex<SandboxCache>>,
}

impl RuntimeService {
    pub fn new() -> Self {
        RuntimeService { sandboxes: Default::default() }
    }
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
        // TODO: RuntimeServiceErrors

        // Handle Request
        let r = request.into_inner();
        // Handle Config
        let config = r.config.expect("config from pod sandbox request");
        // Check for Windows config (currently unsupported)
        let windows = config.clone().windows;
        if windows.is_some() {
            panic!("Windows architecture is currently unsupported.") // TODO Unsure if we want to panic here?
        }

        let mut sandboxes = self.sandboxes.lock().await;

        // Extract the metadata (name, uid, etc)
        let metadata = config.clone().metadata.expect("metadata from config");
        let sandbox_id = metadata.name;
        // Extract the Linux config (OCI and runtime parameters, security context, etc)
        let _linux =
            config.clone().linux.expect("linux from pod sandbox config");
        let oci_builder =
            AuraeOCIBuilder::new().overload_pod_sandbox_config(config);

        // TODO Switch on "KernelSpec" which is a field that we will add to the RunPodSandboxRequest message
        // TODO Switch on KernelSpec (if exists) and toggle between "VM Mode" and "Container Mode"
        // TODO Switch on "WASM" which is a field that we will add to the RunPodSandboxRequest
        // TODO We made the decision to create a "KernelSpec" *name structure that will be how we distinguish between VMs and Containers

        let sandbox = {
            // Initialize a new container builder with the AURAE_SELF_IDENTIFIER name as the "init" container running a recursive Auraed
            let container_builder = ContainerBuilder::new(
                AURAE_SELF_IDENTIFIER.to_string(),
                SyscallType::default(),
            );

            let bundle_path = crate::AURAED_RUNTIME
                .get()
                .expect("runtime")
                .bundles_dir()
                .join(AURAE_SELF_IDENTIFIER);

            // Spawn auraed here
            // TODO Check if sandbox already exists?
            let _spawned = spawn_auraed_oci_to(
                bundle_path.clone(),
                oci_builder.build().expect("building pod oci spec"),
            );

            let pod_path = crate::AURAED_RUNTIME
                .get()
                .expect("runtime")
                .pods_dir()
                .join(sandbox_id.clone());

            // Define the init container startup environment
            let mut init_container = container_builder
                .with_root_path(pod_path)
                .expect("Setting pods directory")
                .as_init(bundle_path)
                .with_systemd(false)
                .build()
                .expect("failed building pod sandbox: ensure valid OCI spec and proper container starting point");

            // Start the init container
            init_container.start().expect("starting pod sandbox");

            // Assemble the pod sandbox from the init container
            let sandbox_builder =
                SandboxBuilder::new(sandbox_id.clone(), init_container);
            sandbox_builder.build()
        };

        sandboxes.add(sandbox_id.clone(), sandbox)?;

        Ok(Response::new(RunPodSandboxResponse { pod_sandbox_id: sandbox_id }))
    }

    async fn stop_pod_sandbox(
        &self,
        request: Request<StopPodSandboxRequest>,
    ) -> Result<Response<StopPodSandboxResponse>, Status> {
        let sandbox_id = request.into_inner().pod_sandbox_id;

        let mut sandboxes = self.sandboxes.lock().await;
        let sandbox = sandboxes.get_mut(&sandbox_id)?;
        sandbox.init.kill(SIGKILL, false).map_err(|e| {
            RuntimeServiceError::KillError { sandbox_id, error: e.to_string() }
        })?;
        Ok(Response::new(StopPodSandboxResponse {}))
    }

    async fn remove_pod_sandbox(
        &self,
        request: Request<RemovePodSandboxRequest>,
    ) -> Result<Response<RemovePodSandboxResponse>, Status> {
        let sandbox_id = request.into_inner().pod_sandbox_id;
        let mut sandboxes = self.sandboxes.lock().await;
        if sandboxes.get(&sandbox_id)?.init.status()
            != libcontainer::container::ContainerStatus::Stopped
        {
            return Err(
                RuntimeServiceError::SandboxNotExited { sandbox_id }.into()
            );
        }
        sandboxes.remove(&sandbox_id)?;
        Ok(Response::new(RemovePodSandboxResponse {}))
    }

    async fn pod_sandbox_status(
        &self,
        request: Request<PodSandboxStatusRequest>,
    ) -> Result<Response<PodSandboxStatusResponse>, Status> {
        let sandbox_id = request.into_inner().pod_sandbox_id;
        let sandboxes = self.sandboxes.lock().await;
        let state = sandboxes.get(&sandbox_id)?.init.status();
        // FIXME: this needs to be mapped more correctly.
        let container_status = proto::cri::ContainerStatus {
            id: sandbox_id,
            state: state as i32,
            ..Default::default()
        };
        Ok(Response::new(PodSandboxStatusResponse {
            status: None,
            info: Default::default(),
            containers_statuses: vec![container_status],
            timestamp: Utc::now().timestamp(),
        }))
    }

    async fn list_pod_sandbox(
        &self,
        _request: Request<ListPodSandboxRequest>,
    ) -> Result<Response<ListPodSandboxResponse>, Status> {
        // TODO: filter
        let sandboxes = self.sandboxes.lock().await;
        let all_sandboxes = sandboxes.list()?;
        Ok(Response::new(ListPodSandboxResponse {
            items: all_sandboxes
                .iter()
                .map(|s| PodSandbox {
                    // TODO: other fields
                    id: s.init.id().to_string(),
                    ..Default::default()
                })
                .collect(),
        }))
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
        _request: Request<CreateContainerRequest>,
    ) -> Result<Response<CreateContainerResponse>, Status> {
        // Handle Request
        // let r = request.into_inner();
        // // Handle Config
        // let config = r.config.expect("config from create container request");
        // // Metadata
        // let metadata = config.metadata.expect("metadata from config");
        //
        // // TODO: Pull sandbox from cache
        // // TODO schedule as tenant container

        Err(Status::unimplemented("CreateContainer is not implemented"))
    }

    async fn start_container(
        &self,
        _request: Request<StartContainerRequest>,
    ) -> Result<Response<StartContainerResponse>, Status> {
        Err(Status::unimplemented("StartContainer is not implemented"))
    }

    async fn stop_container(
        &self,
        _request: Request<StopContainerRequest>,
    ) -> Result<Response<StopContainerResponse>, Status> {
        Err(Status::unimplemented("StopContainer is not implemented"))
    }

    async fn remove_container(
        &self,
        _request: Request<RemoveContainerRequest>,
    ) -> Result<Response<RemoveContainerResponse>, Status> {
        Err(Status::unimplemented("RemoveContainer is not implemented"))
    }

    async fn list_containers(
        &self,
        _request: Request<ListContainersRequest>,
    ) -> Result<Response<ListContainersResponse>, Status> {
        Err(Status::unimplemented("ListContainers is not implemented"))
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
        _request: Request<ContainerStatusRequest>,
    ) -> Result<Response<ContainerStatusResponse>, Status> {
        Err(Status::unimplemented("ContainerStatus is not implemented"))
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
        _request: Request<ReopenContainerLogRequest>,
    ) -> Result<Response<ReopenContainerLogResponse>, Status> {
        Err(Status::unimplemented("ReopenContainerLog is not implemented"))
    }

    async fn exec_sync(
        &self,
        _request: Request<ExecSyncRequest>,
    ) -> Result<Response<ExecSyncResponse>, Status> {
        Err(Status::unimplemented("ExecSync is not implemented"))
    }

    async fn exec(
        &self,
        _request: Request<ExecRequest>,
    ) -> Result<Response<ExecResponse>, Status> {
        Err(Status::unimplemented("Exec is not implemented"))
    }

    async fn attach(
        &self,
        _request: Request<AttachRequest>,
    ) -> Result<Response<AttachResponse>, Status> {
        Err(Status::unimplemented("Attach is not implemented"))
    }

    async fn port_forward(
        &self,
        _request: Request<PortForwardRequest>,
    ) -> Result<Response<PortForwardResponse>, Status> {
        Err(Status::unimplemented("PortForward is not implemented"))
    }

    async fn container_stats(
        &self,
        _request: Request<ContainerStatsRequest>,
    ) -> Result<Response<ContainerStatsResponse>, Status> {
        Err(Status::unimplemented("ContainerStats is not implemented"))
    }

    async fn list_container_stats(
        &self,
        _request: Request<ListContainerStatsRequest>,
    ) -> Result<Response<ListContainerStatsResponse>, Status> {
        Err(Status::unimplemented("ListContainerStats is not implemented"))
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

        Ok(Response::new(StatusResponse {
            status: Some(RuntimeStatus { conditions }),
            info,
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
