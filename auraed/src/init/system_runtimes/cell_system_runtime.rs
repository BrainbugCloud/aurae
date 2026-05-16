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

use std::path::PathBuf;

use super::{SocketStream, SystemRuntime, SystemRuntimeError};
use crate::AURAED_RUNTIME;
use crate::init::{
    BANNER, logging, sigchld_reaper,
    system_runtimes::create_unix_socket_stream,
};
use anyhow::anyhow;
use tonic::async_trait;
use tracing::info;

pub(crate) struct CellSystemRuntime;

#[async_trait]
impl SystemRuntime for CellSystemRuntime {
    async fn init(
        self,
        verbose: bool,
        socket_address: Option<String>,
    ) -> Result<SocketStream, SystemRuntimeError> {
        println!("{BANNER}");
        logging::init(verbose, false)?;
        info!("Running as a cell");

        // Inside a cell auraed is pid 1 of the namespace; same reasoning
        // as Pid1SystemRuntime — reap reparented orphans.
        sigchld_reaper::set_child_subreaper().map_err(|e| {
            SystemRuntimeError::Other(anyhow!(
                "cell: set_child_subreaper failed: {e}"
            ))
        })?;
        sigchld_reaper::spawn_reaper_task()?;
        info!("Registered child subreaper and SIGCHLD reaper");

        create_unix_socket_stream(
            socket_address.map(PathBuf::from).unwrap_or_else(|| {
                AURAED_RUNTIME.get().expect("runtime").default_socket_address()
            }),
        )
        .await
    }
}
