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

//! Bridge networking for CRI pod sandboxes.
//!
//! Each sandbox with its own network namespace gets a veth pair: the host
//! end is enslaved to the `aurae0` bridge (created on demand, owning the
//! gateway address of [`POD_SUBNET`]), the peer becomes `eth0` inside the
//! sandbox with a `/16` address and a default route via the bridge. The
//! pod address is what `PodSandboxStatus.network.ip` reports, and it is
//! reachable from the host (and every other pod on the node) over the
//! bridge — the equivalent of the CNI `bridge` plugin, without egress NAT.
//!
//! Host port mappings are served by a per-mapping TCP proxy task on the
//! host side (see [`spawn_host_port_proxies`]): no iptables dependency.

use futures::stream::TryStreamExt;
use nix::sched::{CloneFlags, setns};
use proto::cri::{PortMapping, Protocol};
use rtnetlink::{
    Handle, LinkBridge, LinkUnspec, LinkVeth, RouteMessageBuilder,
};
use std::collections::HashSet;
use std::net::Ipv4Addr;
use std::os::fd::AsFd;
use std::path::{Path, PathBuf};
use tokio::task::JoinHandle;
use tracing::{info, warn};

/// The node-local pod subnet: `10.88.0.0/16`, gateway `10.88.0.1` on the
/// bridge. The same default subnet containerd's bundled CNI config uses.
const POD_SUBNET_PREFIX: u8 = 16;
const GATEWAY: Ipv4Addr = Ipv4Addr::new(10, 88, 0, 1);
const BRIDGE_NAME: &str = "aurae0";

fn net_error(context: &str, e: impl std::fmt::Display) -> String {
    format!("{context}: {e}")
}

/// Host-side veth name for a sandbox: unique per sandbox id and within
/// IFNAMSIZ (15 bytes).
fn host_veth_name(sandbox_id: &str) -> String {
    let short: String = sandbox_id.chars().take(11).collect();
    format!("aur{short}")
}

/// Pick a free pod address: hash the sandbox id into the /16 host part
/// and linearly probe past collisions. `in_use` is the set of addresses
/// of every live sandbox.
pub fn allocate_pod_ip(
    sandbox_id: &str,
    in_use: &HashSet<Ipv4Addr>,
) -> Result<Ipv4Addr, String> {
    let mut hash: u32 = 5381;
    for byte in sandbox_id.bytes() {
        hash = hash.wrapping_mul(33) ^ u32::from(byte);
    }
    // Skip .0.0 (network), .0.1 (gateway), .255.255 (broadcast).
    let span = (1u32 << (32 - POD_SUBNET_PREFIX)) - 3;
    for probe in 0..span {
        let offset = 2 + (hash.wrapping_add(probe) % span);
        let ip = Ipv4Addr::from(u32::from(GATEWAY) - 1 + offset);
        if !in_use.contains(&ip) {
            return Ok(ip);
        }
    }
    Err("pod subnet exhausted".to_string())
}

/// Attach a sandbox to the bridge network: create the veth pair, move
/// the peer into the init process's network namespace, and configure
/// addresses and routes on both sides. Idempotent per sandbox (a stale
/// host veth from a crashed run is replaced).
pub async fn setup_sandbox_network(
    sandbox_id: &str,
    init_pid: i32,
    pod_ip: Ipv4Addr,
) -> Result<(), String> {
    let (connection, handle, _) = rtnetlink::new_connection()
        .map_err(|e| net_error("netlink connect", e))?;
    let _conn = tokio::spawn(connection);

    ensure_bridge(&handle).await?;

    let host_name = host_veth_name(sandbox_id);
    // A leftover host end from a previous life of this sandbox id would
    // fail the pair creation; remove it first.
    if let Some(index) = link_index(&handle, &host_name).await? {
        let _ = handle.link().del(index).execute().await;
    }
    // The peer keeps a temporary name until it moves into the sandbox
    // namespace (eth0 may already exist on the host side).
    let peer_name = format!("aurp{}", &host_name[3..]);
    handle
        .link()
        .add(LinkVeth::new(&host_name, &peer_name).build())
        .execute()
        .await
        .map_err(|e| net_error("veth add", e))?;

    let host_index = link_index(&handle, &host_name)
        .await?
        .ok_or_else(|| net_error("veth host end", "not found after add"))?;
    let peer_index = link_index(&handle, &peer_name)
        .await?
        .ok_or_else(|| net_error("veth peer end", "not found after add"))?;
    let bridge_index = link_index(&handle, BRIDGE_NAME)
        .await?
        .ok_or_else(|| net_error(BRIDGE_NAME, "bridge disappeared"))?;

    // Host end: enslave to the bridge and bring up.
    handle
        .link()
        .set(
            LinkUnspec::new_with_index(host_index)
                .controller(bridge_index)
                .up()
                .build(),
        )
        .execute()
        .await
        .map_err(|e| net_error("veth host setup", e))?;

    // Move the peer into the sandbox's network namespace.
    handle
        .link()
        .set(
            LinkUnspec::new_with_index(peer_index)
                .setns_by_pid(init_pid as u32)
                .build(),
        )
        .execute()
        .await
        .map_err(|e| net_error("veth move to sandbox netns", e))?;

    configure_sandbox_side(init_pid, peer_name, pod_ip).await
}

/// Create the `aurae0` bridge with the gateway address if it does not
/// exist yet; tolerate every already-exists case so concurrent sandbox
/// creations race benignly.
async fn ensure_bridge(handle: &Handle) -> Result<(), String> {
    if link_index(handle, BRIDGE_NAME).await?.is_none()
        && let Err(e) = handle
            .link()
            .add(LinkBridge::new(BRIDGE_NAME).build())
            .execute()
            .await
        && !already_exists(&e)
    {
        return Err(net_error("bridge add", e));
    }
    let index = link_index(handle, BRIDGE_NAME)
        .await?
        .ok_or_else(|| net_error(BRIDGE_NAME, "not found after add"))?;
    if let Err(e) = handle
        .address()
        .add(index, GATEWAY.into(), POD_SUBNET_PREFIX)
        .execute()
        .await
        && !already_exists(&e)
    {
        return Err(net_error("bridge address", e));
    }
    handle
        .link()
        .set(LinkUnspec::new_with_index(index).up().build())
        .execute()
        .await
        .map_err(|e| net_error("bridge up", e))?;
    Ok(())
}

/// Configure the sandbox side of the veth from inside its network
/// namespace: rename to eth0, set the pod address, bring lo and eth0 up,
/// and add the default route via the bridge.
///
/// Runs on a dedicated OS thread that exits when done — NOT on
/// `spawn_blocking`: setns(CLONE_NEWNET) binds the calling thread to the
/// sandbox namespace for the rest of its life, and a pooled blocking
/// thread would return to tokio's shared pool still inside the sandbox
/// netns. Hyper resolves DNS via getaddrinfo on that same pool, so a
/// poisoned thread makes later image pulls send their DNS queries from
/// inside a sandbox, where the node's resolver is unreachable.
async fn configure_sandbox_side(
    init_pid: i32,
    peer_name: String,
    pod_ip: Ipv4Addr,
) -> Result<(), String> {
    let ns_path = PathBuf::from(format!("/proc/{init_pid}/ns/net"));
    let (tx, rx) = tokio::sync::oneshot::channel();
    let _ = std::thread::Builder::new()
        .name("sandbox-netns".to_string())
        .spawn(move || {
            let _ = tx.send(configure_in_netns(&ns_path, &peer_name, pod_ip));
        })
        .map_err(|e| net_error("spawn netns thread", e))?;
    rx.await.map_err(|e| net_error("sandbox netns task", e))?
}

/// Body of the dedicated netns thread: enter the namespace, then drive
/// the netlink configuration on a private single-threaded runtime.
fn configure_in_netns(
    ns_path: &Path,
    peer_name: &str,
    pod_ip: Ipv4Addr,
) -> Result<(), String> {
    let ns = std::fs::File::open(ns_path)
        .map_err(|e| net_error("open sandbox netns", e))?;
    setns(ns.as_fd(), CloneFlags::CLONE_NEWNET)
        .map_err(|e| net_error("enter sandbox netns", e))?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_io()
        .build()
        .map_err(|e| net_error("netns runtime", e))?;
    let peer_name = peer_name.to_string();
    runtime.block_on(async move {
        let (connection, handle, _) = rtnetlink::new_connection()
            .map_err(|e| net_error("netlink connect (netns)", e))?;
        let _conn = tokio::spawn(connection);

        let eth_index = link_index(&handle, &peer_name)
            .await?
            .ok_or_else(|| net_error(&peer_name, "missing in netns"))?;
        handle
            .link()
            .set(
                LinkUnspec::new_with_index(eth_index)
                    .name("eth0".to_string())
                    .build(),
            )
            .execute()
            .await
            .map_err(|e| net_error("rename eth0", e))?;
        if let Err(e) = handle
            .address()
            .add(eth_index, pod_ip.into(), POD_SUBNET_PREFIX)
            .execute()
            .await
            && !already_exists(&e)
        {
            return Err(net_error("pod address", e));
        }
        handle
            .link()
            .set(LinkUnspec::new_with_index(eth_index).up().build())
            .execute()
            .await
            .map_err(|e| net_error("eth0 up", e))?;

        if let Some(lo_index) = link_index(&handle, "lo").await? {
            let _ = handle
                .link()
                .set(LinkUnspec::new_with_index(lo_index).up().build())
                .execute()
                .await;
        }

        let route = RouteMessageBuilder::<Ipv4Addr>::new()
            .destination_prefix(Ipv4Addr::UNSPECIFIED, 0)
            .gateway(GATEWAY)
            .output_interface(eth_index)
            .build();
        if let Err(e) = handle.route().add(route).execute().await
            && !already_exists(&e)
        {
            return Err(net_error("default route", e));
        }
        Ok(())
    })
}

/// Delete the host end of a sandbox's veth pair. Best-effort: the kernel
/// removes the pair with the namespace anyway when the init process dies;
/// this only cleans up eagerly.
pub async fn teardown_sandbox_network(sandbox_id: &str) {
    let Ok((connection, handle, _)) = rtnetlink::new_connection() else {
        return;
    };
    let _conn = tokio::spawn(connection);
    let host_name = host_veth_name(sandbox_id);
    match link_index(&handle, &host_name).await {
        Ok(Some(index)) => {
            if let Err(e) = handle.link().del(index).execute().await {
                warn!("failed to delete {host_name}: {e}");
            }
        }
        Ok(None) => {}
        Err(e) => warn!("failed to look up {host_name}: {e}"),
    }
}

/// Spawn one host-side TCP proxy task per TCP port mapping with a host
/// port, forwarding host connections to the pod address. The returned
/// handles must be aborted when the sandbox stops.
pub async fn spawn_host_port_proxies(
    sandbox_id: &str,
    pod_ip: Ipv4Addr,
    port_mappings: &[PortMapping],
) -> Vec<JoinHandle<()>> {
    let mut proxies = Vec::new();
    for mapping in port_mappings {
        if mapping.host_port <= 0 {
            continue;
        }
        if mapping.protocol != Protocol::Tcp as i32 {
            warn!(
                "sandbox '{sandbox_id}': unsupported {:?} host port \
                 mapping {} ignored (TCP only)",
                mapping.protocol, mapping.host_port
            );
            continue;
        }
        let host_port = mapping.host_port as u16;
        let container_port = mapping.container_port as u16;
        let host_ip = if mapping.host_ip.is_empty() {
            "0.0.0.0".to_string()
        } else {
            mapping.host_ip.clone()
        };
        let listener =
            match tokio::net::TcpListener::bind((host_ip.as_str(), host_port))
                .await
            {
                Ok(listener) => listener,
                Err(e) => {
                    warn!(
                        "sandbox '{sandbox_id}': cannot bind host port \
                     {host_ip}:{host_port}: {e}"
                    );
                    continue;
                }
            };
        info!(
            "sandbox '{sandbox_id}': forwarding {host_ip}:{host_port} -> \
             {pod_ip}:{container_port}"
        );
        proxies.push(tokio::spawn(async move {
            loop {
                let Ok((mut inbound, _)) = listener.accept().await else {
                    break;
                };
                let target = (pod_ip, container_port);
                let _conn = tokio::spawn(async move {
                    match tokio::net::TcpStream::connect(target).await {
                        Ok(mut outbound) => {
                            let _ = tokio::io::copy_bidirectional(
                                &mut inbound,
                                &mut outbound,
                            )
                            .await;
                        }
                        Err(e) => {
                            warn!(
                                "host port proxy to {}:{} failed: {e}",
                                target.0, target.1
                            );
                        }
                    }
                });
            }
        }));
    }
    proxies
}

/// The first global (non-loopback) IPv4 address of the host, reported as
/// the pod IP for host-network sandboxes.
pub async fn host_primary_ip() -> Option<Ipv4Addr> {
    let (connection, handle, _) = rtnetlink::new_connection().ok()?;
    let _conn = tokio::spawn(connection);
    let mut addresses = handle.address().get().execute();
    while let Ok(Some(message)) = addresses.try_next().await {
        for attribute in &message.attributes {
            if let netlink_packet_route::address::AddressAttribute::Address(
                std::net::IpAddr::V4(ip),
            ) = attribute
                && !ip.is_loopback()
                && !ip.is_link_local()
            {
                return Some(*ip);
            }
        }
    }
    None
}

async fn link_index(
    handle: &Handle,
    name: &str,
) -> Result<Option<u32>, String> {
    let mut links = handle.link().get().match_name(name.to_string()).execute();
    match links.try_next().await {
        Ok(Some(link)) => Ok(Some(link.header.index)),
        // rtnetlink surfaces "no such device" as an error, not None.
        Ok(None) => Ok(None),
        Err(rtnetlink::Error::NetlinkError(message))
            if message.code.map(|code| code.get() == -nix::libc::ENODEV)
                == Some(true) =>
        {
            Ok(None)
        }
        Err(e) => Err(net_error(name, e)),
    }
}

fn already_exists(e: &rtnetlink::Error) -> bool {
    matches!(
        e,
        rtnetlink::Error::NetlinkError(message)
            if message.code.map(|code| code.get() == -nix::libc::EEXIST)
                == Some(true)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pod_ip_allocation_is_stable_and_collision_free() {
        let mut in_use = HashSet::new();
        let first = allocate_pod_ip("sandbox-a", &in_use).expect("allocate");
        assert_eq!(
            first,
            allocate_pod_ip("sandbox-a", &in_use).expect("allocate again"),
            "allocation must be deterministic for the same sandbox id"
        );
        assert!(first.octets()[0] == 10 && first.octets()[1] == 88);
        assert_ne!(first, GATEWAY);

        let _ = in_use.insert(first);
        let second = allocate_pod_ip("sandbox-a", &in_use).expect("probe");
        assert_ne!(first, second, "in-use address must be probed past");
    }

    #[test]
    fn veth_names_fit_ifnamsiz() {
        let name = host_veth_name("0123456789abcdef0123456789abcdef");
        // The peer name is "aurp" + the same suffix, so the host name must
        // leave one byte of headroom under IFNAMSIZ.
        assert!(name.len() <= 14);
        assert_eq!(name, "aur0123456789a");
    }
}
