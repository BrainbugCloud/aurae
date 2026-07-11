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
#![allow(dead_code)]

use super::AURAE_SELF_IDENTIFIER;
use super::container::{TenantContainer, recover_tenants};
use super::error::{Result, RuntimeServiceError};
use libcontainer::container::{Container, ContainerStatus};
use proto::cri::{
    LinuxPodSandboxStatus, Namespace, PodSandbox, PodSandboxConfig,
    PodSandboxNetworkStatus, PodSandboxState, PodSandboxStatus,
};
use serde::{Deserialize, Serialize};
use std::net::Ipv4Addr;
use std::path::Path;
use std::sync::{Arc, Mutex};
use tokio::task::JoinHandle;
use tracing::warn;

/// On-disk name of the persisted sandbox spec, stored in the sandbox's pod
/// directory next to the init container state so sandboxes can be
/// reconstructed after an auraed restart.
const SANDBOX_SPEC_FILENAME: &str = "sandbox.json";

/// The persisted identity and kubelet-provided configuration of a pod
/// sandbox. Everything the CRI status/list surface must echo back verbatim
/// (metadata, labels, annotations) lives here, not in the init container.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SandboxSpec {
    /// The unique runtime id of the sandbox (a generated uuid; the
    /// kubelet-provided metadata is not unique across k8s namespaces).
    pub id: String,
    /// The full `PodSandboxConfig` the kubelet passed to `RunPodSandbox`.
    pub config: PodSandboxConfig,
    /// Named runtime handler used for this sandbox (empty = default).
    pub runtime_handler: String,
    /// Creation timestamp in nanoseconds since the epoch.
    pub created_at: i64,
    /// The sandbox's address on the node's pod bridge (or the host's
    /// primary address for host-network sandboxes), reported in
    /// `PodSandboxStatus.network`.
    #[serde(default)]
    pub pod_ip: Option<Ipv4Addr>,
}

#[derive(Debug, Clone)]
pub struct Sandbox {
    /// Persisted identity + kubelet config for this sandbox.
    pub(crate) spec: SandboxSpec,

    /// Init containers are the "preliminary" container that is used to begin
    /// the isolation process in a sandbox.
    ///
    /// The init container will most often be a spawned "auraed" instance
    /// running in a new namespace isolation zone that is unshared from the
    /// host namespaces.
    pub(crate) init: Container,

    /// Tenants are the arbitrary workloads running alongside the init
    /// containers in an Aurae pod.
    ///
    /// These are usually things like an OCI compatible container image such
    /// as "nginx" or "busybox".
    ///
    /// In the case of large enterprise workload management, these specifically
    /// are "your app".
    pub(crate) tenants: Vec<TenantContainer>,

    /// Host-side TCP proxy tasks serving this sandbox's host port
    /// mappings; aborted when the sandbox stops. Not persisted — proxies
    /// die with the daemon.
    pub(crate) port_proxies: Arc<Mutex<Vec<JoinHandle<()>>>>,
}

impl Sandbox {
    pub fn new(spec: SandboxSpec, init: Container) -> Sandbox {
        Sandbox {
            spec,
            init,
            tenants: vec![],
            port_proxies: Arc::new(Mutex::new(vec![])),
        }
    }

    /// Stop serving this sandbox's host port mappings.
    pub fn abort_port_proxies(&self) {
        let mut proxies =
            self.port_proxies.lock().unwrap_or_else(|e| e.into_inner());
        for proxy in proxies.drain(..) {
            proxy.abort();
        }
    }

    pub fn id(&self) -> &str {
        &self.spec.id
    }

    /// CRI sandbox state derived from the init container: a sandbox is ready
    /// only while its init container is running.
    pub fn state(&self) -> PodSandboxState {
        match self.init.status() {
            ContainerStatus::Running => PodSandboxState::SandboxReady,
            _ => PodSandboxState::SandboxNotready,
        }
    }

    /// Re-read the init container status from disk so state reflects
    /// processes that exited outside our control (e.g. killed by the OOM
    /// killer, or while auraed was down). Failures are logged, not fatal:
    /// the cached status is the best remaining answer.
    pub fn refresh(&mut self) {
        if let Err(e) = self.init.refresh_status() {
            warn!(
                "failed to refresh status of sandbox '{}': {e}",
                self.spec.id
            );
        }
    }

    /// The full status message for `PodSandboxStatus`. Annotations and labels
    /// are echoed back verbatim from the original config, per the CRI
    /// contract.
    pub fn status(&self) -> PodSandboxStatus {
        let config = &self.spec.config;
        let namespace_options = config
            .linux
            .as_ref()
            .and_then(|linux| linux.security_context.as_ref())
            .and_then(|sc| sc.namespace_options.clone());
        PodSandboxStatus {
            id: self.spec.id.clone(),
            metadata: config.metadata.clone(),
            state: self.state() as i32,
            created_at: self.spec.created_at,
            network: self.spec.pod_ip.map(|ip| PodSandboxNetworkStatus {
                ip: ip.to_string(),
                additional_ips: vec![],
            }),
            linux: Some(LinuxPodSandboxStatus {
                namespaces: Some(Namespace { options: namespace_options }),
            }),
            labels: config.labels.clone(),
            annotations: config.annotations.clone(),
            runtime_handler: self.spec.runtime_handler.clone(),
        }
    }

    /// The list-item view of this sandbox for `ListPodSandbox`.
    pub fn to_pod_sandbox(&self) -> PodSandbox {
        let config = &self.spec.config;
        PodSandbox {
            id: self.spec.id.clone(),
            metadata: config.metadata.clone(),
            state: self.state() as i32,
            created_at: self.spec.created_at,
            labels: config.labels.clone(),
            annotations: config.annotations.clone(),
            runtime_handler: self.spec.runtime_handler.clone(),
        }
    }

    /// Persist the sandbox spec into the sandbox's pod directory so the
    /// sandbox can be recovered after an auraed restart.
    pub fn save_spec(&self, pod_dir: &Path) -> Result<()> {
        let contents = serde_json::to_vec_pretty(&self.spec).map_err(|e| {
            RuntimeServiceError::PersistError {
                sandbox_id: self.spec.id.clone(),
                error: e.to_string(),
            }
        })?;
        std::fs::write(pod_dir.join(SANDBOX_SPEC_FILENAME), contents).map_err(
            |e| RuntimeServiceError::PersistError {
                sandbox_id: self.spec.id.clone(),
                error: e.to_string(),
            },
        )
    }

    /// Reconstruct a sandbox from its pod directory: the persisted spec plus
    /// the libcontainer state of the init container.
    pub fn recover(pod_dir: &Path) -> Result<Sandbox> {
        let sandbox_id = pod_dir
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_default();
        let persist_error = |error: String| RuntimeServiceError::PersistError {
            sandbox_id: sandbox_id.clone(),
            error,
        };

        let contents = std::fs::read(pod_dir.join(SANDBOX_SPEC_FILENAME))
            .map_err(|e| persist_error(e.to_string()))?;
        let spec: SandboxSpec = serde_json::from_slice(&contents)
            .map_err(|e| persist_error(e.to_string()))?;

        let mut init = Container::load(pod_dir.join(AURAE_SELF_IDENTIFIER))
            .map_err(|e| persist_error(e.to_string()))?;
        // The init container may have exited while auraed was down.
        if let Err(e) = init.refresh_status() {
            warn!(
                "failed to refresh status of recovered sandbox '{}': {e}",
                spec.id
            );
        }

        let mut sandbox = Sandbox::new(spec, init);
        sandbox.tenants = recover_tenants(pod_dir);
        Ok(sandbox)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sandbox_spec_json_roundtrip() {
        let spec = SandboxSpec {
            id: "abc123".to_string(),
            config: PodSandboxConfig {
                metadata: Some(proto::cri::PodSandboxMetadata {
                    name: "nginx".to_string(),
                    uid: "uid-1".to_string(),
                    namespace: "default".to_string(),
                    attempt: 1,
                }),
                hostname: "nginx".to_string(),
                labels: std::collections::HashMap::from([(
                    "app".to_string(),
                    "nginx".to_string(),
                )]),
                ..Default::default()
            },
            runtime_handler: String::new(),
            created_at: 1234567890,
            pod_ip: Some(Ipv4Addr::new(10, 88, 1, 2)),
        };

        let json = serde_json::to_vec(&spec).expect("serialize sandbox spec");
        let restored: SandboxSpec =
            serde_json::from_slice(&json).expect("deserialize sandbox spec");

        assert_eq!(restored.id, spec.id);
        assert_eq!(restored.created_at, spec.created_at);
        assert_eq!(restored.config.hostname, "nginx");
        assert_eq!(restored.config.metadata.expect("metadata").name, "nginx");
        assert_eq!(
            restored.config.labels.get("app").map(String::as_str),
            Some("nginx")
        );
    }
}
