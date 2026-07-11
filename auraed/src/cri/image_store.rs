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

//! A content-addressed, on-disk store for OCI images pulled over the CRI
//! ImageService.
//!
//! Layout under the store root:
//!
//! ```text
//! blobs/sha256/<hex>   compressed layer + config blobs, content-addressed
//! index/<hex>.json     one ImageRecord per image id (the config digest)
//! ```
//!
//! Following containerd's convention, the image id is the image *config*
//! digest, so the same image pulled under different tags — or from
//! different registries — merges into a single record with the union of
//! its references.

use oci_client::client::{ClientConfig, ImageData};
use oci_client::secrets::RegistryAuth;
use oci_client::{Client, Reference, manifest};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use tokio::sync::RwLock;
use tracing::{info, warn};

use super::error::ImageServiceError;

/// Layer media types accepted on pull: the docker and OCI tar variants in
/// gzip and uncompressed form — everything [`unpack_layer`] can extract.
const ACCEPTED_LAYER_MEDIA_TYPES: &[&str] = &[
    manifest::IMAGE_LAYER_MEDIA_TYPE,
    manifest::IMAGE_LAYER_GZIP_MEDIA_TYPE,
    manifest::IMAGE_DOCKER_LAYER_TAR_MEDIA_TYPE,
    manifest::IMAGE_DOCKER_LAYER_GZIP_MEDIA_TYPE,
];

/// Everything the CRI needs to report about a stored image, persisted as
/// one JSON file per image so the store survives daemon restarts.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ImageRecord {
    /// Image id: the config digest (`sha256:<hex>`).
    pub id: String,
    /// Tag references (`registry/repository:tag`) resolving to this image.
    pub repo_tags: Vec<String>,
    /// Digest references (`registry/repository@sha256:<hex>`).
    pub repo_digests: Vec<String>,
    /// Total compressed size (config + layers) in bytes.
    pub size: u64,
    /// Numeric uid from the image config's `User`, if numeric.
    pub uid: Option<i64>,
    /// User name from the image config's `User`, if not numeric.
    pub username: String,
    /// Digests of the blobs (config + layers) backing this image.
    pub blobs: Vec<String>,
    /// Layer digests in manifest (application) order, for unpacking into
    /// a container rootfs. Subset of `blobs`.
    #[serde(default)]
    pub layers: Vec<String>,
}

pub struct ImageStore {
    root: PathBuf,
    client: Client,
    index: RwLock<HashMap<String, ImageRecord>>,
}

impl std::fmt::Debug for ImageStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ImageStore").field("root", &self.root).finish()
    }
}

impl ImageStore {
    /// Open the store at `root`, rebuilding the in-memory index from any
    /// records persisted by a previous daemon. Unreadable records are
    /// skipped, never fatal: a broken record must not take down the daemon.
    pub fn new(root: PathBuf) -> Self {
        let mut index = HashMap::new();
        if let Ok(entries) = std::fs::read_dir(root.join("index")) {
            for entry in entries.flatten() {
                match std::fs::read(entry.path())
                    .map_err(|e| e.to_string())
                    .and_then(|data| {
                        serde_json::from_slice::<ImageRecord>(&data)
                            .map_err(|e| e.to_string())
                    }) {
                    Ok(record) => {
                        info!("Recovered image '{}' from store", record.id);
                        let _ = index.insert(record.id.clone(), record);
                    }
                    Err(e) => warn!(
                        "Skipping unreadable image record {}: {e}",
                        entry.path().display()
                    ),
                }
            }
        }
        // The default client resolves multi-arch indexes to the platform
        // auraed is running on and speaks HTTPS with bundled roots.
        let client = Client::new(ClientConfig::default());
        ImageStore { root, client, index: RwLock::new(index) }
    }

    /// Pull `image_ref` from its registry and record it. Returns the image
    /// id (config digest), which doubles as `PullImageResponse.image_ref`.
    pub async fn pull(
        &self,
        image_ref: &str,
        auth: &RegistryAuth,
    ) -> Result<String, ImageServiceError> {
        let reference = parse_reference(image_ref)?;
        let data = self
            .client
            .pull(&reference, auth, ACCEPTED_LAYER_MEDIA_TYPES.to_vec())
            .await
            .map_err(|e| ImageServiceError::PullError {
                reference: image_ref.to_string(),
                error: error_chain(&e),
            })?;
        self.record_pulled(&reference, data).await
    }

    /// Persist the blobs of a pulled image and merge its references into
    /// the index. Split from [`pull`] so it is testable without a registry.
    pub async fn record_pulled(
        &self,
        reference: &Reference,
        data: ImageData,
    ) -> Result<String, ImageServiceError> {
        let store_error = |error: String| ImageServiceError::StoreError {
            reference: reference.whole(),
            error,
        };

        let manifest = data.manifest.as_ref().ok_or_else(|| {
            store_error("registry returned no image manifest".to_string())
        })?;
        let id = manifest.config.digest.clone();

        // Persist the blobs (content-addressed, so rewrites are idempotent).
        let mut blobs = vec![manifest.config.digest.clone()];
        let mut size = data.config.data.len() as u64;
        self.write_blob(&manifest.config.digest, &data.config.data)
            .await
            .map_err(store_error)?;
        for layer in &data.layers {
            // Layers arrive in download-completion order, not manifest
            // order, so name each blob by its own content digest.
            let digest = layer.sha256_digest();
            size += layer.data.len() as u64;
            self.write_blob(&digest, &layer.data).await.map_err(store_error)?;
            blobs.push(digest);
        }

        // Unpack order must be manifest order, not download order.
        let layers: Vec<String> =
            manifest.layers.iter().map(|layer| layer.digest.clone()).collect();

        let (uid, username) = parse_image_user(&data.config.data);
        let (repo_tag, repo_digest) = image_references(reference, &data);

        let mut index = self.index.write().await;
        // A reference points to exactly one image: pulling a tag that
        // moved to new content steals it from the old record.
        for other in index.values_mut() {
            if other.id == id {
                continue;
            }
            if let Some(tag) = &repo_tag {
                other.repo_tags.retain(|t| t != tag);
            }
            if let Some(digest) = &repo_digest {
                other.repo_digests.retain(|d| d != digest);
            }
        }
        let record = index.entry(id.clone()).or_insert_with(|| ImageRecord {
            id: id.clone(),
            repo_tags: vec![],
            repo_digests: vec![],
            size,
            uid,
            username,
            blobs,
            layers: vec![],
        });
        record.layers = layers;
        if let Some(tag) = repo_tag
            && !record.repo_tags.contains(&tag)
        {
            record.repo_tags.push(tag);
        }
        if let Some(digest) = repo_digest
            && !record.repo_digests.contains(&digest)
        {
            record.repo_digests.push(digest);
        }
        let record = record.clone();
        self.persist_record(&record).await.map_err(store_error)?;
        Ok(id)
    }

    /// Resolve a CRI image reference — an image id (`sha256:...`), a tag
    /// reference, or a digest reference — to a stored image.
    pub async fn resolve(&self, image_ref: &str) -> Option<ImageRecord> {
        let index = self.index.read().await;
        if image_ref.starts_with("sha256:") {
            return index.get(image_ref).cloned();
        }
        let reference = Reference::try_from(image_ref).ok()?;
        let whole = reference.whole();
        // A `repo:tag@digest` query matches on its canonical digest form.
        let canonical_digest = reference.digest().map(|digest| {
            Reference::with_digest(
                reference.registry().to_string(),
                reference.repository().to_string(),
                digest.to_string(),
            )
            .whole()
        });
        index
            .values()
            .find(|record| {
                record.repo_tags.contains(&whole)
                    || record.repo_digests.contains(&whole)
                    || canonical_digest
                        .as_ref()
                        .is_some_and(|d| record.repo_digests.contains(d))
            })
            .cloned()
    }

    /// All stored images.
    pub async fn list(&self) -> Vec<ImageRecord> {
        self.index.read().await.values().cloned().collect()
    }

    /// Remove the image `image_ref` resolves to, including all of its
    /// references (matching containerd: removing by one tag removes the
    /// image). Idempotent: unknown references are not an error.
    pub async fn remove(
        &self,
        image_ref: &str,
    ) -> Result<(), ImageServiceError> {
        let Some(record) = self.resolve(image_ref).await else {
            return Ok(()); // already gone; RemoveImage must be idempotent
        };
        let store_error = |error: String| ImageServiceError::StoreError {
            reference: image_ref.to_string(),
            error,
        };

        let mut index = self.index.write().await;
        let _ = index.remove(&record.id);
        let record_path = self.record_path(&record.id);
        if let Err(e) = tokio::fs::remove_file(&record_path).await
            && e.kind() != std::io::ErrorKind::NotFound
        {
            return Err(store_error(format!(
                "removing {}: {e}",
                record_path.display()
            )));
        }
        // Drop blobs no surviving image references.
        for blob in &record.blobs {
            if index.values().any(|other| other.blobs.contains(blob)) {
                continue;
            }
            if let Some(path) = self.blob_path(blob)
                && let Err(e) = tokio::fs::remove_file(&path).await
                && e.kind() != std::io::ErrorKind::NotFound
            {
                warn!("Failed to remove blob {}: {e}", path.display());
            }
        }
        Ok(())
    }

    /// Read and parse the image's config blob into the execution defaults
    /// (entrypoint, cmd, env, working dir, user) a container inherits.
    pub async fn read_exec_config(
        &self,
        record: &ImageRecord,
    ) -> Result<ImageExecConfig, ImageServiceError> {
        let store_error = |error: String| ImageServiceError::StoreError {
            reference: record.id.clone(),
            error,
        };
        let path = self
            .blob_path(&record.id)
            .ok_or_else(|| store_error("malformed image id".to_string()))?;
        let data = tokio::fs::read(&path).await.map_err(|e| {
            store_error(format!("reading config {}: {e}", path.display()))
        })?;
        parse_exec_config(&data).map_err(store_error)
    }

    /// Unpack the image's layers (in manifest order) into `rootfs`,
    /// applying OCI whiteouts. `rootfs` is created if missing.
    pub async fn unpack(
        &self,
        record: &ImageRecord,
        rootfs: &Path,
    ) -> Result<(), ImageServiceError> {
        let store_error = |error: String| ImageServiceError::StoreError {
            reference: record.id.clone(),
            error,
        };
        let layers: Vec<PathBuf> = record
            .layers
            .iter()
            .map(|digest| {
                self.blob_path(digest).ok_or_else(|| {
                    store_error(format!("malformed layer digest '{digest}'"))
                })
            })
            .collect::<Result<_, _>>()?;
        if layers.is_empty() {
            return Err(store_error(
                "image record has no layers (pulled by an older auraed?)"
                    .to_string(),
            ));
        }
        let rootfs = rootfs.to_path_buf();
        tokio::task::spawn_blocking(move || {
            std::fs::create_dir_all(&rootfs)
                .map_err(|e| format!("creating {}: {e}", rootfs.display()))?;
            for layer in layers {
                unpack_layer(&layer, &rootfs)?;
            }
            Ok(())
        })
        .await
        .map_err(|e| store_error(format!("unpack task failed: {e}")))?
        .map_err(store_error)
    }

    /// Bytes and inodes used by the store on disk, for `ImageFsInfo`.
    pub fn disk_usage(&self) -> (u64, u64) {
        let mut used_bytes = 0;
        let mut inodes_used = 0;
        for entry in walkdir::WalkDir::new(&self.root)
            .into_iter()
            .filter_map(|entry| entry.ok())
        {
            inodes_used += 1;
            if let Ok(metadata) = entry.metadata()
                && metadata.is_file()
            {
                used_bytes += metadata.len();
            }
        }
        (used_bytes, inodes_used)
    }

    /// The store's root directory (the `ImageFsInfo` mountpoint).
    pub fn root(&self) -> &Path {
        &self.root
    }

    fn blob_path(&self, digest: &str) -> Option<PathBuf> {
        let hex = digest.strip_prefix("sha256:")?;
        Some(self.root.join("blobs").join("sha256").join(hex))
    }

    fn record_path(&self, id: &str) -> PathBuf {
        let hex = id.strip_prefix("sha256:").unwrap_or(id);
        self.root.join("index").join(format!("{hex}.json"))
    }

    async fn write_blob(
        &self,
        digest: &str,
        data: &[u8],
    ) -> Result<(), String> {
        let path = self
            .blob_path(digest)
            .ok_or_else(|| format!("malformed blob digest '{digest}'"))?;
        let parent = path.parent().expect("blob path always has a parent");
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|e| format!("creating {}: {e}", parent.display()))?;
        tokio::fs::write(&path, data)
            .await
            .map_err(|e| format!("writing {}: {e}", path.display()))
    }

    async fn persist_record(&self, record: &ImageRecord) -> Result<(), String> {
        let path = self.record_path(&record.id);
        let parent = path.parent().expect("record path always has a parent");
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|e| format!("creating {}: {e}", parent.display()))?;
        let data = serde_json::to_vec(record)
            .map_err(|e| format!("serializing image record: {e}"))?;
        tokio::fs::write(&path, data)
            .await
            .map_err(|e| format!("writing {}: {e}", path.display()))
    }
}

/// The execution defaults of an OCI image config that CRI containers
/// inherit when the kubelet leaves the corresponding field unset.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ImageExecConfig {
    pub entrypoint: Vec<String>,
    pub cmd: Vec<String>,
    pub env: Vec<String>,
    pub working_dir: String,
}

fn parse_exec_config(config_data: &[u8]) -> Result<ImageExecConfig, String> {
    // Deserialize only the execution section: the full
    // `oci_spec::image::ImageConfiguration` rejects configs missing the
    // required `architecture`/`os` fields, and we must tolerate those.
    #[derive(Deserialize)]
    struct ImageConfiguration {
        config: Option<RawExecConfig>,
    }
    #[derive(Deserialize, Default)]
    struct RawExecConfig {
        #[serde(rename = "Entrypoint")]
        entrypoint: Option<Vec<String>>,
        #[serde(rename = "Cmd")]
        cmd: Option<Vec<String>>,
        #[serde(rename = "Env")]
        env: Option<Vec<String>>,
        #[serde(rename = "WorkingDir")]
        working_dir: Option<String>,
    }
    let configuration: ImageConfiguration = serde_json::from_slice(config_data)
        .map_err(|e| format!("parsing image config: {e}"))?;
    let raw = configuration.config.unwrap_or_default();
    Ok(ImageExecConfig {
        entrypoint: raw.entrypoint.unwrap_or_default(),
        cmd: raw.cmd.unwrap_or_default(),
        env: raw.env.unwrap_or_default(),
        working_dir: raw.working_dir.unwrap_or_default(),
    })
}

/// OCI image-spec whiteout markers.
const WHITEOUT_PREFIX: &str = ".wh.";
const OPAQUE_WHITEOUT: &str = ".wh..wh..opq";

/// Extract one layer tarball onto `rootfs`, applying whiteouts. Layers are
/// stored compressed as pulled; the compression is sniffed from the blob's
/// magic bytes (gzip or plain tar — zstd layers are rejected on pull).
fn unpack_layer(blob: &Path, rootfs: &Path) -> Result<(), String> {
    let layer_error =
        |e: &dyn std::fmt::Display| format!("layer {}: {e}", blob.display());

    // Pass 1: apply whiteouts so removals never clobber files this same
    // layer adds.
    let mut archive = open_layer(blob).map_err(|e| layer_error(&e))?;
    for entry in archive.entries().map_err(|e| layer_error(&e))? {
        let entry = entry.map_err(|e| layer_error(&e))?;
        let path = entry.path().map_err(|e| layer_error(&e))?.into_owned();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let parent = path.parent().unwrap_or_else(|| Path::new(""));
        if name == OPAQUE_WHITEOUT {
            let dir = rootfs.join(parent);
            if let Ok(entries) = std::fs::read_dir(&dir) {
                for child in entries.flatten() {
                    remove_path(&child.path());
                }
            }
        } else if let Some(target) = name.strip_prefix(WHITEOUT_PREFIX) {
            remove_path(&rootfs.join(parent).join(target));
        }
    }

    // Pass 2: extract everything that is not a whiteout marker.
    let mut archive = open_layer(blob).map_err(|e| layer_error(&e))?;
    archive.set_preserve_permissions(true);
    archive.set_preserve_ownerships(nix::unistd::geteuid().is_root());
    archive.set_unpack_xattrs(false);
    for entry in archive.entries().map_err(|e| layer_error(&e))? {
        let mut entry = entry.map_err(|e| layer_error(&e))?;
        let path = entry.path().map_err(|e| layer_error(&e))?;
        if path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with(WHITEOUT_PREFIX))
        {
            continue;
        }
        let path = path.into_owned();
        let _ = entry
            .unpack_in(rootfs)
            .map_err(|e| format!("extracting {}: {e}", path.display()))?;
    }
    Ok(())
}

/// Best-effort removal for whiteout targets; a missing target is normal
/// (the lower layers may not be part of this image).
fn remove_path(path: &Path) {
    let result = if path.is_dir() && !path.is_symlink() {
        std::fs::remove_dir_all(path)
    } else {
        std::fs::remove_file(path)
    };
    if let Err(e) = result
        && e.kind() != std::io::ErrorKind::NotFound
    {
        warn!("Failed to apply whiteout for {}: {e}", path.display());
    }
}

fn open_layer(
    blob: &Path,
) -> std::io::Result<tar::Archive<Box<dyn std::io::Read>>> {
    let mut file = std::fs::File::open(blob)?;
    let mut magic = [0u8; 2];
    let n = std::io::Read::read(&mut file, &mut magic)?;
    let _ = std::io::Seek::seek(&mut file, std::io::SeekFrom::Start(0))?;
    let reader: Box<dyn std::io::Read> = if n == 2 && magic == [0x1f, 0x8b] {
        Box::new(flate2::read::GzDecoder::new(file))
    } else {
        Box::new(file)
    };
    Ok(tar::Archive::new(reader))
}

/// Flatten an error and its source chain into one line. oci-client wraps
/// reqwest errors whose Display hides the interesting cause (DNS failure,
/// TLS, connect timeout) one or two levels down the chain.
fn error_chain(e: &dyn std::error::Error) -> String {
    let mut message = e.to_string();
    let mut source = e.source();
    while let Some(cause) = source {
        message.push_str(&format!(": {cause}"));
        source = cause.source();
    }
    message
}

pub fn parse_reference(
    image_ref: &str,
) -> Result<Reference, ImageServiceError> {
    Reference::try_from(image_ref).map_err(|e| {
        ImageServiceError::InvalidReference {
            reference: image_ref.to_string(),
            reason: e.to_string(),
        }
    })
}

/// The tag and digest references a pull records, both in the normalized
/// `registry/repository[...]` form the kubelet and critest expect back in
/// `repo_tags`/`repo_digests`.
///
/// A pull by digest records only that digest (no tag was resolved). A pull
/// by tag records the tag plus the digest the registry resolved it to.
fn image_references(
    reference: &Reference,
    data: &ImageData,
) -> (Option<String>, Option<String>) {
    let digest_reference = |digest: &str| {
        Reference::with_digest(
            reference.registry().to_string(),
            reference.repository().to_string(),
            digest.to_string(),
        )
        .whole()
    };
    let repo_tag = reference.tag().map(|tag| {
        Reference::with_tag(
            reference.registry().to_string(),
            reference.repository().to_string(),
            tag.to_string(),
        )
        .whole()
    });
    let repo_digest = match reference.digest() {
        Some(digest) => Some(digest_reference(digest)),
        None => data.digest.as_deref().map(digest_reference),
    };
    (repo_tag, repo_digest)
}

/// Map the `User` field of an OCI image config to the CRI `uid`/`username`
/// split: a numeric user (optionally `uid:gid`) is a uid, anything else is
/// a user name, and the two are mutually exclusive.
fn parse_image_user(config_data: &[u8]) -> (Option<i64>, String) {
    // Deserialize only the field we need: the full
    // `oci_spec::image::ImageConfiguration` rejects configs missing the
    // required `architecture`/`os` fields, and we must tolerate those.
    #[derive(Deserialize)]
    struct ImageConfiguration {
        config: Option<ExecutionConfig>,
    }
    #[derive(Deserialize)]
    struct ExecutionConfig {
        #[serde(rename = "User")]
        user: Option<String>,
    }
    let user = serde_json::from_slice::<ImageConfiguration>(config_data)
        .ok()
        .and_then(|configuration| configuration.config?.user)
        .unwrap_or_default();
    let user = user.split(':').next().unwrap_or_default();
    if user.is_empty() {
        return (None, String::new());
    }
    match user.parse::<i64>() {
        Ok(uid) => (Some(uid), String::new()),
        Err(_) => (None, user.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use oci_client::client::{Config, ImageLayer};
    use oci_client::manifest::OciImageManifest;

    /// A well-formed (64 hex chars) but arbitrary manifest digest,
    /// parameterized by a repeated nibble so tests can vary it.
    fn fake_digest(nibble: char) -> String {
        format!("sha256:{}", nibble.to_string().repeat(64))
    }

    fn test_image_data(
        config_json: &str,
        layers: Vec<&[u8]>,
        manifest_digest: &str,
    ) -> ImageData {
        let config = Config::oci_v1(config_json.as_bytes().to_vec(), None);
        let layers: Vec<ImageLayer> = layers
            .into_iter()
            .map(|data| ImageLayer::oci_v1_gzip(data.to_vec(), None))
            .collect();
        let manifest = OciImageManifest::build(&layers, &config, None);
        ImageData {
            layers,
            digest: Some(manifest_digest.to_string()),
            config,
            manifest: Some(manifest),
        }
    }

    fn test_store() -> (tempfile::TempDir, ImageStore) {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = ImageStore::new(dir.path().to_path_buf());
        (dir, store)
    }

    #[tokio::test]
    async fn record_pull_by_tag_sets_tag_and_resolved_digest() {
        let (_dir, store) = test_store();
        let manifest_digest = fake_digest('f');
        let reference = parse_reference("registry.k8s.io/e2e/busybox:1.29")
            .expect("reference");
        let data = test_image_data("{}", vec![b"layer"], &manifest_digest);
        let id = store.record_pulled(&reference, data).await.expect("record");

        let record = store
            .resolve("registry.k8s.io/e2e/busybox:1.29")
            .await
            .expect("resolves by tag");
        assert_eq!(record.id, id);
        assert_eq!(
            record.repo_tags,
            vec!["registry.k8s.io/e2e/busybox:1.29".to_string()]
        );
        assert_eq!(
            record.repo_digests,
            vec![format!("registry.k8s.io/e2e/busybox@{manifest_digest}")]
        );
        assert!(record.size > 0);
        // Resolvable by id and by recorded digest too.
        assert!(store.resolve(&id).await.is_some());
        assert!(
            store
                .resolve(&format!(
                    "registry.k8s.io/e2e/busybox@{manifest_digest}"
                ))
                .await
                .is_some()
        );
    }

    #[tokio::test]
    async fn record_pull_by_digest_records_no_tag() {
        let (_dir, store) = test_store();
        let manifest_digest = fake_digest('d');
        let data = test_image_data("{}", vec![b"layer"], &manifest_digest);
        let reference = parse_reference(&format!(
            "registry.k8s.io/e2e/busybox@{manifest_digest}"
        ))
        .expect("reference");
        let _ = store.record_pulled(&reference, data).await.expect("record");

        let record = store
            .resolve(&format!("registry.k8s.io/e2e/busybox@{manifest_digest}"))
            .await
            .expect("resolves by digest");
        assert!(record.repo_tags.is_empty());
        assert_eq!(
            record.repo_digests,
            vec![format!("registry.k8s.io/e2e/busybox@{manifest_digest}")]
        );
    }

    #[tokio::test]
    async fn same_image_under_multiple_tags_merges_into_one_record() {
        let (_dir, store) = test_store();
        for tag in ["one", "two", "three"] {
            let reference =
                parse_reference(&format!("registry.k8s.io/e2e/busybox:{tag}"))
                    .expect("reference");
            let data = test_image_data("{}", vec![b"layer"], &fake_digest('f'));
            let _ =
                store.record_pulled(&reference, data).await.expect("record");
        }
        let images = store.list().await;
        assert_eq!(images.len(), 1);
        assert_eq!(images[0].repo_tags.len(), 3);
    }

    #[tokio::test]
    async fn same_image_from_two_registries_merges_and_removes_together() {
        let (_dir, store) = test_store();
        for registry in ["registry.k8s.io", "quay.io"] {
            let reference =
                parse_reference(&format!("{registry}/e2e/busybox:1.29"))
                    .expect("reference");
            let data = test_image_data("{}", vec![b"layer"], &fake_digest('f'));
            let _ =
                store.record_pulled(&reference, data).await.expect("record");
        }
        let images = store.list().await;
        assert_eq!(images.len(), 1);
        assert_eq!(images[0].repo_tags.len(), 2);

        // Removing by one tag removes the image and every reference.
        store.remove("quay.io/e2e/busybox:1.29").await.expect("remove");
        assert!(
            store.resolve("registry.k8s.io/e2e/busybox:1.29").await.is_none()
        );
        assert!(store.list().await.is_empty());
        // Idempotent on the second call.
        store.remove("quay.io/e2e/busybox:1.29").await.expect("remove again");
    }

    #[tokio::test]
    async fn moved_tag_is_stolen_from_the_old_image() {
        let (_dir, store) = test_store();
        let reference = parse_reference("registry.k8s.io/e2e/busybox:latest")
            .expect("reference");
        let old = test_image_data("{}", vec![b"old layer"], &fake_digest('0'));
        let _ = store.record_pulled(&reference, old).await.expect("record");
        let new = test_image_data(
            "{\"os\":\"linux\"}",
            vec![b"new layer"],
            &fake_digest('2'),
        );
        let _ = store.record_pulled(&reference, new).await.expect("record");

        let record = store
            .resolve("registry.k8s.io/e2e/busybox:latest")
            .await
            .expect("tag resolves to the new image");
        // The old image survives (still addressable by id) but lost the tag.
        let orphaned = store
            .list()
            .await
            .into_iter()
            .find(|other| other.id != record.id)
            .expect("old image still stored");
        assert!(orphaned.repo_tags.is_empty());
    }

    #[tokio::test]
    async fn store_recovers_records_and_shares_blobs_across_images() {
        let dir = tempfile::tempdir().expect("tempdir");
        let shared_layer: &[u8] = b"shared layer";
        {
            let store = ImageStore::new(dir.path().to_path_buf());
            let one =
                parse_reference("registry.k8s.io/e2e/one:1").expect("ref");
            let data =
                test_image_data("{}", vec![shared_layer], &fake_digest('1'));
            let _ = store.record_pulled(&one, data).await.expect("record");
            let two =
                parse_reference("registry.k8s.io/e2e/two:1").expect("ref");
            let data = test_image_data(
                "{\"os\":\"linux\"}",
                vec![shared_layer],
                &fake_digest('2'),
            );
            let _ = store.record_pulled(&two, data).await.expect("record");
        }

        // A fresh store over the same root sees both images...
        let store = ImageStore::new(dir.path().to_path_buf());
        assert_eq!(store.list().await.len(), 2);
        let (used_bytes, _) = store.disk_usage();
        assert!(used_bytes > 0);

        // ...and removing one image keeps the layer the other still needs.
        let shared_digest =
            ImageLayer::oci_v1_gzip(shared_layer.to_vec(), None)
                .sha256_digest();
        store.remove("registry.k8s.io/e2e/one:1").await.expect("remove");
        let blob_path = store.blob_path(&shared_digest).expect("blob path");
        assert!(blob_path.exists(), "shared blob must survive");
        store.remove("registry.k8s.io/e2e/two:1").await.expect("remove");
        assert!(!blob_path.exists(), "orphaned blob must be deleted");
    }

    #[test]
    fn image_user_maps_to_uid_or_username() {
        let config =
            |user: &str| format!("{{\"config\":{{\"User\":\"{user}\"}}}}");
        assert_eq!(
            parse_image_user(config("1002").as_bytes()),
            (Some(1002), String::new())
        );
        assert_eq!(
            parse_image_user(config("1003:2002").as_bytes()),
            (Some(1003), String::new())
        );
        assert_eq!(
            parse_image_user(config("webserver").as_bytes()),
            (None, "webserver".to_string())
        );
        assert_eq!(
            parse_image_user(config("webserver:group").as_bytes()),
            (None, "webserver".to_string())
        );
        assert_eq!(parse_image_user(b"{}"), (None, String::new()));
    }
}
