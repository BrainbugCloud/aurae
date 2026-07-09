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

use client::ClientError;
use thiserror::Error;
use tonic::Status;
use tracing::error;

pub(crate) type Result<T> = std::result::Result<T, RuntimeServiceError>;

#[derive(Debug, Error)]
pub enum RuntimeServiceError {
    #[error("sandbox '{sandbox_id}' already exists")]
    SandboxExists { sandbox_id: String },
    #[error("sandbox '{sandbox_id}' not found")]
    SandboxNotFound { sandbox_id: String },
    #[error("invalid pod sandbox config: {reason}")]
    InvalidPodSandboxConfig { reason: String },
    #[error("failed to create sandbox '{sandbox_id}': {error}")]
    CreateError { sandbox_id: String, error: String },
    #[error("Failed to kill sandbox '{sandbox_id}': {error}")]
    KillError { sandbox_id: String, error: String },
    #[error("failed to remove sandbox '{sandbox_id}': {error}")]
    RemoveError { sandbox_id: String, error: String },
    #[error("failed to persist sandbox '{sandbox_id}': {error}")]
    PersistError { sandbox_id: String, error: String },
    #[error("container '{container_id}' not found")]
    ContainerNotFound { container_id: String },
    #[error("invalid container config: {reason}")]
    InvalidContainerConfig { reason: String },
    #[error(
        "container '{container_id}' failed during {operation}: {error}"
    )]
    ContainerError {
        container_id: String,
        operation: &'static str,
        error: String,
    },
    #[error(transparent)]
    ClientError(#[from] ClientError),
}

#[derive(Debug, Error)]
pub enum ImageServiceError {
    #[error("invalid image reference '{reference}': {reason}")]
    InvalidReference { reference: String, reason: String },
    #[error("failed to pull image '{reference}': {error}")]
    PullError { reference: String, error: String },
    #[error("image store failure for '{reference}': {error}")]
    StoreError { reference: String, error: String },
}

impl From<ImageServiceError> for Status {
    fn from(err: ImageServiceError) -> Self {
        let msg = err.to_string();
        error!("{msg}");
        match err {
            ImageServiceError::InvalidReference { .. } => {
                Status::invalid_argument(msg)
            }
            ImageServiceError::PullError { .. }
            | ImageServiceError::StoreError { .. } => Status::internal(msg),
        }
    }
}

impl From<RuntimeServiceError> for Status {
    fn from(err: RuntimeServiceError) -> Self {
        let msg = err.to_string();
        error!("{msg}");
        match err {
            RuntimeServiceError::SandboxExists { .. } => {
                Status::already_exists(msg)
            }
            RuntimeServiceError::SandboxNotFound { .. } => {
                Status::not_found(msg)
            }
            RuntimeServiceError::InvalidPodSandboxConfig { .. }
            | RuntimeServiceError::InvalidContainerConfig { .. } => {
                Status::invalid_argument(msg)
            }
            RuntimeServiceError::ContainerNotFound { .. } => {
                Status::not_found(msg)
            }
            RuntimeServiceError::CreateError { .. }
            | RuntimeServiceError::KillError { .. }
            | RuntimeServiceError::RemoveError { .. }
            | RuntimeServiceError::PersistError { .. }
            | RuntimeServiceError::ContainerError { .. } => {
                Status::internal(msg)
            }
            RuntimeServiceError::ClientError(e) => match e {
                ClientError::ConnectionError(_) => Status::unavailable(msg),
                ClientError::Other(_) => Status::unknown(msg),
            },
        }
    }
}
