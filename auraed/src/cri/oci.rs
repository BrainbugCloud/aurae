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
/* -------------------------------------------------------------------------- *\
 *             Apache 2.0 License Copyright © 2022-2023 The Aurae Authors          *
 *                                                                            *
 *                +--------------------------------------------+              *
 *                |   █████╗ ██╗   ██╗██████╗  █████╗ ███████╗ |              *
 *                |  ██╔══██╗██║   ██║██╔══██╗██╔══██╗██╔════╝ |              *
 *                |  ███████║██║   ██║██████╔╝███████║█████╗   |              *
 *                |  ██╔══██║██║   ██║██╔══██╗██╔══██║██╔══╝   |              *
 *                |  ██║  ██║╚██████╔╝██║  ██║██║  ██║███████╗ |              *
 *                |  ╚═╝  ╚═╝ ╚═════╝ ╚═╝  ╚═╝╚═╝  ╚═╝╚══════╝ |              *
 *                +--------------------------------------------+              *
 *                                                                            *
 *                         Distributed Systems Runtime                        *
 *                                                                            *
 * -------------------------------------------------------------------------- *
 *                                                                            *
 *   Licensed under the Apache License, Version 2.0 (the "License");          *
 *   you may not use this file except in compliance with the License.         *
 *   You may obtain a copy of the License at                                  *
 *                                                                            *
 *       http://www.apache.org/licenses/LICENSE-2.0                           *
 *                                                                            *
 *   Unless required by applicable law or agreed to in writing, software      *
 *   distributed under the License is distributed on an "AS IS" BASIS,        *
 *   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. *
 *   See the License for the specific language governing permissions and      *
 *   limitations under the License.                                           *
 *                                                                            *
\* -------------------------------------------------------------------------- */

use oci_spec::OciSpecError;
use oci_spec::runtime::{
    Capability, LinuxBuilder, LinuxDeviceCgroupBuilder, LinuxNamespaceBuilder,
    LinuxNamespaceType, LinuxResourcesBuilder, PosixRlimitBuilder,
    PosixRlimitType,
};
use oci_spec::runtime::{
    LinuxCapabilitiesBuilder, MountBuilder, ProcessBuilder, RootBuilder, Spec,
    SpecBuilder, UserBuilder,
};
use proto::cri::{NamespaceMode, PodSandboxConfig};

use super::AURAE_SELF_IDENTIFIER;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

pub struct AuraeOCIBuilder {
    spec_builder: SpecBuilder,
    sandbox_id: Option<String>,
    pod_sandbox_config: Option<PodSandboxConfig>,
}

impl AuraeOCIBuilder {
    pub fn new() -> AuraeOCIBuilder {
        AuraeOCIBuilder {
            spec_builder: SpecBuilder::default()
                .version("1.0.2-dev")
                .root(
                    RootBuilder::default()
                        .path("rootfs")
                        .readonly(false)
                        .build()
                        .expect("default oci: root"),
                )
                .mounts(vec![
                    MountBuilder::default()
                        .destination("/proc")
                        .typ("proc")
                        .source("proc")
                        .build()
                        .expect("default oci: mount /proc"),
                    MountBuilder::default()
                        .destination("/dev")
                        .typ("tmpfs")
                        .source("tmpfs")
                        .options(vec![
                            "nosuid".to_string(),
                            "strictatime".to_string(),
                            "mode=755".to_string(),
                            "size=65536k".to_string(),
                        ])
                        .build()
                        .expect("default oci: mount /dev"),
                    MountBuilder::default()
                        .destination("/dev/pts")
                        .typ("devpts")
                        .source("devpts")
                        .options(vec![
                            "nosuid".to_string(),
                            "noexec".to_string(),
                            "newinstance".to_string(),
                            "ptmxmode=0666".to_string(),
                            "mode=0620".to_string(),
                            "gid=5".to_string(),
                        ])
                        .build()
                        .expect("default oci: mount /dev/pts"),
                    MountBuilder::default()
                        .destination("/dev/shm")
                        .typ("tmpfs")
                        .source("shm")
                        .options(vec![
                            "nosuid".to_string(),
                            "noexec".to_string(),
                            "nodev".to_string(),
                            "mode=1777".to_string(),
                            "size=65536k".to_string(),
                        ])
                        .build()
                        .expect("default oci: mount /dev/shm"),
                    MountBuilder::default()
                        .destination("/dev/mqueue")
                        .typ("mqueue")
                        .source("mqueue")
                        .options(vec![
                            "nosuid".to_string(),
                            "noexec".to_string(),
                            "nodev".to_string(),
                        ])
                        .build()
                        .expect("default oci: mount /dev/mqueue"),
                    MountBuilder::default()
                        .destination("/sys")
                        .typ("sysfs")
                        .source("sysfs")
                        .options(vec![
                            "nosuid".to_string(),
                            "noexec".to_string(),
                            "nodev".to_string(),
                            "ro".to_string(),
                        ])
                        .build()
                        .expect("default oci: mount /sys"),
                    MountBuilder::default()
                        .destination("/sys/fs/cgroup")
                        .typ("cgroup")
                        .source("cgroup")
                        .options(vec![
                            "nosuid".to_string(),
                            "noexec".to_string(),
                            "nodev".to_string(),
                            "relatime".to_string(),
                            "ro".to_string(),
                        ])
                        .build()
                        .expect("default oci: mount /sys/fs/cgroup"),
                    MountBuilder::default()
                        .destination("/run")
                        .typ("tmpfs")
                        .source("tmpfs")
                        .options(vec![
                            "nosuid".to_string(),
                            "strictatime".to_string(),
                            "mode=755".to_string(),
                            "size=65536k".to_string(),
                        ])
                        .build()
                        .expect("default oci: mount /run"),
                    MountBuilder::default()
                        .destination("/etc/aurae")
                        .typ("bind")
                        .source("/etc/aurae")
                        .options(vec![
                            "rbind".to_string(),
                            "rw".to_string(),
                        ])
                        .build()
                        .expect("default oci: mount /etc/aurae"),
                ])
                .process(
                    ProcessBuilder::default()
                        .terminal(false)
                        .user(
                            UserBuilder::default()
                                .uid(0u32)
                                .gid(0u32)
                                .build()
                                .expect("default oci; process.user"),
                        )
                        .args(vec!["init".to_string()])
                        .env(vec![
                            "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin".to_string(),
                            "TERM=xterm".to_string(),
                        ])
                        .cwd("/")
                        // The containerd default capability set: the
                        // sandbox init is a full nested auraed (it reads
                        // PKI material, manages tenant cgroups, binds
                        // sockets), not a pause container.
                        .capabilities(LinuxCapabilitiesBuilder::default()
                            .bounding(default_capabilities())
                            .effective(default_capabilities())
                            .inheritable(default_capabilities())
                            .permitted(default_capabilities())
                            .ambient(default_capabilities())
                            .build()
                            .expect("default oci: process.capabilities"))
                        .rlimits(vec![
                            PosixRlimitBuilder::default()
                                .typ(PosixRlimitType::RlimitNofile)
                                .hard(1024u32)
                                .soft(1024u32)
                                .build().expect("default oci: linux rlimit: RLIMIT_NOFILE"),
                        ])
                        .no_new_privileges(true)
                        .build()
                        .expect("default oci: process"),

                )
                .hostname("aurae")
                .annotations(HashMap::default())
                .linux(LinuxBuilder::default()
                    .resources(LinuxResourcesBuilder::default()
                        .devices(vec![LinuxDeviceCgroupBuilder::default()
                            .allow(false)
                            .access("rwm".to_string())
                            .build().expect("default oci: linux.resources.device")])
                        .build().expect("default oci: linux.resources"))
                    .namespaces(vec![
                        LinuxNamespaceBuilder::default()
                            .typ(LinuxNamespaceType::Pid)
                            .build().expect("default oci: linux.namespaces"),
                        LinuxNamespaceBuilder::default()
                            .typ(LinuxNamespaceType::Network)
                            .build().expect("default oci: linux.namespaces"),
                        LinuxNamespaceBuilder::default()
                            .typ(LinuxNamespaceType::Ipc)
                            .build().expect("default oci: linux.namespaces"),
                        LinuxNamespaceBuilder::default()
                            .typ(LinuxNamespaceType::Uts)
                            .build().expect("default oci: linux.namespaces"),
                        LinuxNamespaceBuilder::default()
                            .typ(LinuxNamespaceType::Mount)
                            .build().expect("default oci: linux.namespaces"),
                    ])
                    .masked_paths(vec![
                        "/proc/acpi".to_string(),
                        "/proc/asound".to_string(),
                        "/proc/kcore".to_string(),
                        "/proc/keys".to_string(),
                        "/proc/latency_stats".to_string(),
                        "/proc/timer_list".to_string(),
                        "/sys/firmware".to_string(),
                        "/proc/scsi".to_string(),
                    ])
                    .readonly_paths(vec![
                        "/proc/bus".to_string(),
                        "/proc/fs".to_string(),
                        "/proc/irq".to_string(),
                        "/proc/sys".to_string(),
                        "/proc/sysrq-trigger".to_string(),
                    ]       )
                    .build().expect("default oci: linux")),
            sandbox_id: None,
            pod_sandbox_config: None,
        }
    }

    /// Record the kubelet-provided `PodSandboxConfig` so `build()` can fold
    /// it into the default spec. The sandbox id keys the sandbox's cgroup
    /// leaf below the kubelet's cgroup parent.
    pub fn overload_pod_sandbox_config(
        mut self,
        sandbox_id: &str,
        config: PodSandboxConfig,
    ) -> AuraeOCIBuilder {
        self.sandbox_id = Some(sandbox_id.to_string());
        self.pod_sandbox_config = Some(config);
        self
    }

    pub fn build(self) -> Result<Spec, OciSpecError> {
        let mut spec = self.spec_builder.build()?;
        if let Some(config) = &self.pod_sandbox_config {
            apply_pod_sandbox_config(
                &mut spec,
                self.sandbox_id.as_deref().unwrap_or_default(),
                config,
            )?;
        }
        Ok(spec)
    }
}

/// Fold the kubelet's `PodSandboxConfig` into the default OCI spec:
/// hostname, cgroup parent, sysctls, and the Linux sandbox security context
/// (run-as uid/gid, read-only rootfs, host namespace modes). Privileged
/// mode, seccomp/AppArmor/SELinux profiles, and user namespaces are not
/// mapped yet.
/// The default capability set granted to the sandbox init container,
/// matching containerd's defaults (notably `DAC_OVERRIDE`: the nested
/// auraed must read PKI material bind-mounted from the host regardless
/// of who owns it there).
fn default_capabilities() -> HashSet<Capability> {
    HashSet::from([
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
    ])
}

fn apply_pod_sandbox_config(
    spec: &mut Spec,
    sandbox_id: &str,
    config: &PodSandboxConfig,
) -> Result<(), OciSpecError> {
    if !config.hostname.is_empty() {
        let _ = spec.set_hostname(Some(config.hostname.clone()));
    }

    let Some(linux_config) = config.linux.as_ref() else {
        return Ok(());
    };

    if let Some(linux) = spec.linux_mut().as_mut() {
        if !linux_config.cgroup_parent.is_empty() {
            // The leaf must keep the `_aurae` suffix: the nested auraed
            // detects its Container context (and so skips the bare-metal
            // pid-1 filesystem init) by its cgroup path ending in
            // AURAE_SELF_IDENTIFIER.
            let _ = linux.set_cgroups_path(Some(PathBuf::from(format!(
                "{}/{}{}",
                linux_config.cgroup_parent, sandbox_id, AURAE_SELF_IDENTIFIER
            ))));
        }

        if !linux_config.sysctls.is_empty() {
            let _ = linux.set_sysctl(Some(linux_config.sysctls.clone()));
        }

        if let Some(namespace_options) = linux_config
            .security_context
            .as_ref()
            .and_then(|sc| sc.namespace_options.as_ref())
        {
            // NamespaceMode::Node shares the host namespace, so the spec
            // must not create a namespace of that type.
            let node = NamespaceMode::Node as i32;
            let mut host_namespaces = Vec::new();
            if namespace_options.network == node {
                host_namespaces.push(LinuxNamespaceType::Network);
            }
            if namespace_options.pid == node {
                host_namespaces.push(LinuxNamespaceType::Pid);
            }
            if namespace_options.ipc == node {
                host_namespaces.push(LinuxNamespaceType::Ipc);
            }
            if !host_namespaces.is_empty()
                && let Some(namespaces) = linux.namespaces_mut().as_mut()
            {
                namespaces.retain(|ns| !host_namespaces.contains(&ns.typ()));
            }
        }
    }

    let Some(security_context) = linux_config.security_context.as_ref() else {
        return Ok(());
    };

    if let Some(run_as_user) = security_context.run_as_user {
        let uid = u32::try_from(run_as_user.value).map_err(|_| {
            OciSpecError::Other(format!(
                "invalid run_as_user uid: {}",
                run_as_user.value
            ))
        })?;
        let gid = match security_context.run_as_group {
            Some(run_as_group) => {
                u32::try_from(run_as_group.value).map_err(|_| {
                    OciSpecError::Other(format!(
                        "invalid run_as_group gid: {}",
                        run_as_group.value
                    ))
                })?
            }
            None => uid,
        };
        if let Some(process) = spec.process_mut().as_mut() {
            let _ = process.user_mut().set_uid(uid).set_gid(gid);
        }
    }

    if security_context.readonly_rootfs
        && let Some(root) = spec.root_mut().as_mut()
    {
        let _ = root.set_readonly(Some(true));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::cri::{
        Int64Value, LinuxPodSandboxConfig, LinuxSandboxSecurityContext,
        NamespaceOption,
    };
    use std::path::Path;

    fn pod_sandbox_config() -> PodSandboxConfig {
        PodSandboxConfig {
            hostname: "pod-host".to_string(),
            linux: Some(LinuxPodSandboxConfig {
                cgroup_parent: "/kubepods/besteffort".to_string(),
                sysctls: HashMap::from([(
                    "net.ipv4.ip_unprivileged_port_start".to_string(),
                    "0".to_string(),
                )]),
                security_context: Some(LinuxSandboxSecurityContext {
                    run_as_user: Some(Int64Value { value: 1000 }),
                    run_as_group: Some(Int64Value { value: 2000 }),
                    readonly_rootfs: true,
                    namespace_options: Some(NamespaceOption {
                        network: NamespaceMode::Node as i32,
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[test]
    fn overload_pod_sandbox_config_applies_kubelet_config() {
        let spec = AuraeOCIBuilder::new()
            .overload_pod_sandbox_config("sandbox-1", pod_sandbox_config())
            .build()
            .expect("building overloaded spec");

        assert_eq!(spec.hostname().as_deref(), Some("pod-host"));

        let linux = spec.linux().as_ref().expect("linux");
        assert_eq!(
            linux.cgroups_path().as_deref(),
            Some(Path::new("/kubepods/besteffort/sandbox-1_aurae"))
        );
        assert_eq!(
            linux
                .sysctl()
                .as_ref()
                .expect("sysctl")
                .get("net.ipv4.ip_unprivileged_port_start")
                .map(String::as_str),
            Some("0")
        );

        // Host networking requested: the network namespace must be gone,
        // the others untouched.
        let namespaces = linux.namespaces().as_ref().expect("namespaces");
        assert!(
            !namespaces
                .iter()
                .any(|ns| ns.typ() == LinuxNamespaceType::Network)
        );
        assert!(
            namespaces.iter().any(|ns| ns.typ() == LinuxNamespaceType::Pid)
        );

        let process = spec.process().as_ref().expect("process");
        assert_eq!(process.user().uid(), 1000);
        assert_eq!(process.user().gid(), 2000);

        assert_eq!(spec.root().as_ref().expect("root").readonly(), Some(true));
    }

    #[test]
    fn default_spec_is_untouched_without_pod_sandbox_config() {
        let spec = AuraeOCIBuilder::new().build().expect("default spec");

        assert_eq!(spec.hostname().as_deref(), Some("aurae"));
        let linux = spec.linux().as_ref().expect("linux");
        assert!(linux.cgroups_path().is_none());
        assert!(
            linux
                .namespaces()
                .as_ref()
                .expect("namespaces")
                .iter()
                .any(|ns| ns.typ() == LinuxNamespaceType::Network)
        );
    }

    #[test]
    fn overload_pod_sandbox_config_rejects_invalid_uid() {
        let mut config = pod_sandbox_config();
        config
            .linux
            .as_mut()
            .expect("linux")
            .security_context
            .as_mut()
            .expect("security context")
            .run_as_user = Some(Int64Value { value: -1 });

        let result = AuraeOCIBuilder::new()
            .overload_pod_sandbox_config("sandbox-1", config)
            .build();

        assert!(result.is_err());
    }
}
