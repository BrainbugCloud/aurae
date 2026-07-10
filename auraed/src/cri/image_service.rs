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

use chrono::Utc;
use oci_client::secrets::RegistryAuth;
use proto::cri::{
    AuthConfig, FilesystemIdentifier, FilesystemUsage, Image,
    ImageFsInfoRequest, ImageFsInfoResponse, ImageSpec, ImageStatusRequest,
    ImageStatusResponse, Int64Value, ListImagesRequest, ListImagesResponse,
    PullImageRequest, PullImageResponse, RemoveImageRequest,
    RemoveImageResponse, StreamImagesRequest, StreamImagesResponse,
    UInt64Value, image_service_server,
};
use std::path::PathBuf;
use std::sync::Arc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use tracing::{info, warn};

use super::image_store::{ImageRecord, ImageStore};

#[derive(Debug, Clone)]
pub struct ImageService {
    // Shared across the clones serving the mTLS and CRI sockets.
    store: Arc<ImageStore>,
}

impl ImageService {
    pub fn new() -> Self {
        let images_dir = crate::AURAED_RUNTIME
            .get()
            .map(|runtime| runtime.images_dir())
            .unwrap_or_else(|| PathBuf::from("/var/run/aurae/images"));
        ImageService { store: Arc::new(ImageStore::new(images_dir)) }
    }

    /// Handle to the shared image store; the `RuntimeService` resolves
    /// container images from the same store this service pulls into.
    pub fn store(&self) -> Arc<ImageStore> {
        self.store.clone()
    }
}

impl Default for ImageService {
    fn default() -> Self {
        Self::new()
    }
}

/// The image reference out of an `ImageSpec`, which every image RPC is
/// keyed by.
fn image_reference(spec: Option<ImageSpec>) -> Result<String, Status> {
    match spec {
        Some(spec) if !spec.image.is_empty() => Ok(spec.image),
        _ => Err(Status::invalid_argument("no image reference provided")),
    }
}

fn registry_auth(auth: Option<AuthConfig>) -> RegistryAuth {
    match auth {
        None => RegistryAuth::Anonymous,
        Some(auth) if !auth.username.is_empty() => {
            RegistryAuth::Basic(auth.username, auth.password)
        }
        Some(auth) if !auth.registry_token.is_empty() => {
            RegistryAuth::Bearer(auth.registry_token)
        }
        Some(auth) if !auth.identity_token.is_empty() => {
            RegistryAuth::Bearer(auth.identity_token)
        }
        Some(auth) => {
            if !auth.auth.is_empty() {
                // The base64 `auth` blob is not supported yet; registries
                // needing it will reject the anonymous pull below.
                warn!(
                    "Ignoring unsupported base64 'auth' field in pull credentials"
                );
            }
            RegistryAuth::Anonymous
        }
    }
}

impl From<ImageRecord> for Image {
    fn from(record: ImageRecord) -> Self {
        Image {
            spec: Some(ImageSpec {
                image: record.id.clone(),
                ..ImageSpec::default()
            }),
            id: record.id,
            repo_tags: record.repo_tags,
            repo_digests: record.repo_digests,
            size: record.size,
            uid: record.uid.map(|value| Int64Value { value }),
            username: record.username,
            pinned: false,
        }
    }
}

#[tonic::async_trait]
impl image_service_server::ImageService for ImageService {
    async fn list_images(
        &self,
        request: Request<ListImagesRequest>,
    ) -> Result<Response<ListImagesResponse>, Status> {
        let filter = request.into_inner().filter.and_then(|f| f.image);
        let images = match filter {
            Some(spec) if !spec.image.is_empty() => {
                self.store.resolve(&spec.image).await.into_iter().collect()
            }
            _ => self.store.list().await,
        };
        Ok(Response::new(ListImagesResponse {
            images: images.into_iter().map(Image::from).collect(),
        }))
    }

    type StreamImagesStream =
        ReceiverStream<Result<StreamImagesResponse, Status>>;

    async fn stream_images(
        &self,
        _request: Request<StreamImagesRequest>,
    ) -> Result<Response<Self::StreamImagesStream>, Status> {
        Err(Status::unimplemented("StreamImages is not implemented"))
    }

    async fn image_status(
        &self,
        request: Request<ImageStatusRequest>,
    ) -> Result<Response<ImageStatusResponse>, Status> {
        let image_ref = image_reference(request.into_inner().image)?;
        // Per the CRI contract an unknown image is not an error: the
        // response simply carries no image.
        let image = self.store.resolve(&image_ref).await.map(Image::from);
        Ok(Response::new(ImageStatusResponse {
            image,
            info: Default::default(),
        }))
    }

    async fn pull_image(
        &self,
        request: Request<PullImageRequest>,
    ) -> Result<Response<PullImageResponse>, Status> {
        let request = request.into_inner();
        let image_ref = image_reference(request.image)?;
        let auth = registry_auth(request.auth);
        info!("Pulling image '{image_ref}'");
        let image_id = self.store.pull(&image_ref, &auth).await?;
        info!("Pulled image '{image_ref}' ({image_id})");
        Ok(Response::new(PullImageResponse { image_ref: image_id }))
    }

    async fn remove_image(
        &self,
        request: Request<RemoveImageRequest>,
    ) -> Result<Response<RemoveImageResponse>, Status> {
        let image_ref = image_reference(request.into_inner().image)?;
        self.store.remove(&image_ref).await?;
        Ok(Response::new(RemoveImageResponse {}))
    }

    async fn image_fs_info(
        &self,
        _request: Request<ImageFsInfoRequest>,
    ) -> Result<Response<ImageFsInfoResponse>, Status> {
        let store = self.store.clone();
        let (used_bytes, inodes_used) =
            tokio::task::spawn_blocking(move || store.disk_usage())
                .await
                .map_err(|e| {
                    Status::internal(format!("image fs scan failed: {e}"))
                })?;
        let image_filesystems = vec![FilesystemUsage {
            timestamp: Utc::now().timestamp_nanos_opt().unwrap_or_default(),
            fs_id: Some(FilesystemIdentifier {
                mountpoint: self.store.root().display().to_string(),
            }),
            used_bytes: Some(UInt64Value { value: used_bytes }),
            inodes_used: Some(UInt64Value { value: inodes_used }),
        }];
        Ok(Response::new(ImageFsInfoResponse {
            image_filesystems,
            container_filesystems: vec![],
        }))
    }
}
