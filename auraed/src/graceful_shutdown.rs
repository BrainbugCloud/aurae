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

use crate::{
    VmService, cells::CellService, discovery::DiscoveryService,
    init::sigchld_reaper,
};
use nix::sys::signal::Signal;
use proto::{
    cells::cell_service_server::CellServiceServer,
    discovery::discovery_service_server::DiscoveryServiceServer,
    vms::vm_service_server::VmServiceServer,
};
use std::borrow::BorrowMut;
use std::time::Duration;
use tokio::{
    signal::unix::SignalKind,
    sync::watch::{Receiver, Sender, channel},
};
use tonic_health::server::HealthReporter;
use tracing::{error, info};

/// Default grace period (matches Docker's `--time` default) for cell
/// executables to react to a forwarded SIGTERM/SIGINT before the SIGKILL
/// cascade runs. Override with `AURAED_SHUTDOWN_GRACE_SECS`.
const DEFAULT_SHUTDOWN_GRACE_SECS: u64 = 10;
const SHUTDOWN_GRACE_ENV: &str = "AURAED_SHUTDOWN_GRACE_SECS";

pub(crate) struct GracefulShutdown {
    health_reporter: HealthReporter,
    cell_service: CellService,
    vm_service: VmService,
    shutdown_broadcaster: Sender<()>,
}

impl GracefulShutdown {
    pub fn new(
        health_reporter: HealthReporter,
        cell_service: CellService,
        vm_service: VmService,
    ) -> Self {
        let (tx, _) = channel(());
        Self {
            health_reporter,
            cell_service,
            vm_service,
            shutdown_broadcaster: tx,
        }
    }

    /// Subscribe to the shutdown broadcast channel
    pub fn subscribe(&self) -> Receiver<()> {
        self.shutdown_broadcaster.subscribe()
    }

    /// Waits for a signal and then...
    /// * Forwards the received signal to every cell executable's process group
    ///   and sleeps a bounded grace period so children can clean up
    /// * Broadcasts a shutdown signal to all subscribers. See [subscribe]
    /// * Waits for all subscribers to drop
    /// * Calls [CellService::free_all]
    /// ---
    /// Signals:
    /// * [SIGTERM]
    /// * [SIGINT]
    /// ---
    /// Returns after processing the first received signal.
    pub async fn wait(mut self) {
        let signal = tokio::select! {
            _ = wait_for_sigterm() => Signal::SIGTERM,
            _ = wait_for_sigint() => Signal::SIGINT,
        };

        info!("received {signal:?}; forwarding to cell executables");
        self.cell_service.signal_all(signal).await;

        let grace = shutdown_grace_period();
        info!(
            "waiting up to {}s for cell executables to exit cleanly",
            grace.as_secs()
        );
        tokio::time::sleep(grace).await;

        // update health reporter
        let health_reporter = self.health_reporter.borrow_mut();
        health_reporter
            .set_not_serving::<CellServiceServer<CellService>>()
            .await;
        health_reporter.set_not_serving::<VmServiceServer<VmService>>().await;
        health_reporter
            .set_not_serving::<DiscoveryServiceServer<DiscoveryService>>()
            .await;

        // health_reporter.set_not_serving::<PodServiceServer<PodService>>().await;

        self.shutdown_broadcaster.send_replace(());
        // wait for all subscribers to drop
        self.shutdown_broadcaster.closed().await;

        // Stop and free all cells. Only free if stopping succeeds.
        if let Err(e) = self.cell_service.stop_all().await {
            error!(
                "Attempt to stop all executables on terminate resulted in error: {e}"
            )
        } else if let Err(e) = self.cell_service.free_all().await {
            error!(
                "Attempt to free all cells on terminate resulted in error: {e}"
            )
        }

        // Stop and free all VMs. Always attempt to free even if stopping fails.
        if let Err(e) = self.vm_service.stop_all().await {
            error!(
                "Attempt to stop all VMs on terminate resulted in error: {e}"
            )
        }

        if let Err(e) = self.vm_service.free_all().await {
            error!(
                "Attempt to free all VMs on terminate resulted in error: {e}"
            )
        }

        // Final sweep: any orphan that became a zombie between the last
        // reaper wake and now (e.g. a grandchild that exited while
        // free_all was running) won't fire SIGCHLD again before exit.
        // Drain them so the namespace dies cleanly.
        sigchld_reaper::reap_all();
    }
}

fn shutdown_grace_period() -> Duration {
    let secs = std::env::var(SHUTDOWN_GRACE_ENV)
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(DEFAULT_SHUTDOWN_GRACE_SECS);
    Duration::from_secs(secs)
}

pub async fn wait_for_sigterm() {
    let mut stream = tokio::signal::unix::signal(SignalKind::terminate())
        .expect("failed to listen for SIGTERM");

    let _ = stream.recv().await;
}

pub async fn wait_for_sigint() {
    let mut stream = tokio::signal::unix::signal(SignalKind::interrupt())
        .expect("failed to listen for SIGINT");

    let _ = stream.recv().await;
}
