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

pub mod image_service;
pub mod image_store;
pub mod oci;
pub mod runtime_service;

mod container;
mod error;
mod logs;
mod network;
mod sandbox;
mod sandbox_cache;
mod seccomp;
pub(crate) mod streaming;

/// The string to refer to the nested runtime spaces for recursive Auraed
/// environments. Doubles as the libcontainer id of every pod sandbox's init
/// container (each sandbox gets its own container root under
/// `pods_dir()/<sandbox_id>/`, so the shared id cannot collide).
pub(crate) const AURAE_SELF_IDENTIFIER: &str = "_aurae";

/// Render the kubelet's pod DNS config into a rootfs as /etc/resolv.conf.
/// Applied to the sandbox init container and every tenant container.
pub(crate) fn write_resolv_conf(
    rootfs: &std::path::Path,
    dns_config: &proto::cri::DnsConfig,
) -> std::io::Result<()> {
    let mut contents = String::new();
    for server in &dns_config.servers {
        contents.push_str(&format!("nameserver {server}\n"));
    }
    if !dns_config.searches.is_empty() {
        contents
            .push_str(&format!("search {}\n", dns_config.searches.join(" ")));
    }
    if !dns_config.options.is_empty() {
        contents
            .push_str(&format!("options {}\n", dns_config.options.join(" ")));
    }
    let etc = rootfs.join("etc");
    std::fs::create_dir_all(&etc)?;
    std::fs::write(etc.join("resolv.conf"), contents)
}
