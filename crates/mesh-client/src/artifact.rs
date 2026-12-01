use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    os::fd::AsRawFd,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU32, AtomicU64, Ordering},
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use mesh_artifact::{
    ArtifactKind as StoredKind, Compression as StoredCompression, Descriptor as StoredDescriptor,
    Digest, DirectoryEntry, DirectoryManifest, Store,
};
use mesh_protocol::v1::{
    ArtifactCacheInventory, ArtifactChunk, ArtifactCompression, ArtifactDescriptor, ArtifactKind,
    ArtifactReadRequest, ArtifactRequest, artifact_service_client::ArtifactServiceClient,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;

use crate::{Token, authenticated, rpc};

const CHUNK_SIZE: usize = 256 * 1024;
const TRANSFER_IDLE: Duration = Duration::from_secs(30);
const UPLOAD_ATTEMPT: Duration = Duration::from_secs(120);

#[derive(Default)]
pub struct Activity {
    pub bytes: AtomicU64,
    pub count: AtomicU32,
    pub received: AtomicU64,
}

struct ActiveDownload<'a>(&'a Activity, u64);

impl Drop for ActiveDownload<'_> {
    fn drop(&mut self) {
        self.0.bytes.fetch_sub(self.1, Ordering::Relaxed);
        self.0.count.fetch_sub(1, Ordering::Relaxed);
    }
}

pub async fn upload_file(
    client: &mut ArtifactServiceClient<Channel>,
    token: &Token,
    path: &Path,
    kind: StoredKind,
    compression: StoredCompression,
) -> Result<ArtifactDescriptor> {
    let source = path.to_path_buf();
    let (mut file, digest, size) = tokio::task::spawn_blocking(move || -> Result<_> {
        let mut file = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(source)?;
        ensure!(
            file.metadata()?.is_file(),
            "artifact source must be a regular file"
        );
        let (digest, size) = Digest::hash_reader(&mut file)?;
        Ok((file, digest, size))
    })
    .await??;
    let descriptor = StoredDescriptor { digest, size, kind };
    let (offset, complete) = remote_offset(client, token, &descriptor).await?;
    if complete {
        return Ok(to_wire_descriptor(&descriptor));
    }
    let expected = descriptor.clone();
    upload_stream(client, token, descriptor, move |sender| {
        file.seek(SeekFrom::Start(offset))?;
        produce_reader(&mut file, &expected, offset, compression, sender)
    })
    .await
}

pub async fn upload_directory(
    client: &mut ArtifactServiceClient<Channel>,
    token: &Token,
    directory: &Path,
    compression: StoredCompression,
) -> Result<ArtifactDescriptor> {
    let directory = directory.to_path_buf();
    let tree = tokio::task::spawn_blocking(move || scan_directory(&directory)).await??;
    let mut entries = Vec::with_capacity(tree.files.len());
    for (source, relative, executable) in tree.files {
        let uploaded = upload_file(client, token, &source, StoredKind::Output, compression).await?;
        entries.push(DirectoryEntry {
            path: relative,
            digest: uploaded.digest.parse().map_err(anyhow::Error::msg)?,
            size: uploaded.size,
            executable,
        });
    }
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    let manifest = serde_json::to_vec(&DirectoryManifest {
        version: 1,
        entries,
        directories: tree.directories,
    })?;
    ensure!(
        manifest.len() <= 16 * 1024 * 1024,
        "directory manifest exceeds size limit"
    );
    let temporary = std::env::temp_dir().join(format!(
        "mesh-directory-manifest-{}-{}",
        std::process::id(),
        hex::encode(crate::random::<12>()?)
    ));
    tokio::task::spawn_blocking({
        let temporary = temporary.clone();
        move || -> std::io::Result<()> {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(temporary)?;
            file.write_all(&manifest)?;
            file.sync_all()
        }
    })
    .await??;
    let result = upload_file(
        client,
        token,
        &temporary,
        StoredKind::DirectoryManifest,
        compression,
    )
    .await;
    let _ = tokio::task::spawn_blocking(move || fs::remove_file(temporary)).await;
    result
}

pub async fn upload_cached(
    client: &mut ArtifactServiceClient<Channel>,
    token: &Token,
    store: Store,
    descriptor: StoredDescriptor,
    compression: StoredCompression,
) -> Result<ArtifactDescriptor> {
    let (offset, complete) = remote_offset(client, token, &descriptor).await?;
    if complete {
        return Ok(to_wire_descriptor(&descriptor));
    }
    let expected = descriptor.clone();
    let upload = upload_stream(client, token, descriptor, move |sender| {
        let chunks = store.read_chunks(expected.digest, offset, CHUNK_SIZE, compression)?;
        let mut first = true;
        for chunk in chunks {
            let (chunk_offset, data) = chunk?;
            sender
                .blocking_send(ArtifactChunk {
                    artifact: first.then(|| to_wire_descriptor(&expected)),
                    offset: chunk_offset,
                    data,
                    compression: to_wire_compression(compression),
                })
                .map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::BrokenPipe, "upload stopped")
                })?;
            first = false;
        }
        if first {
            sender
                .blocking_send(ArtifactChunk {
                    artifact: Some(to_wire_descriptor(&expected)),
                    offset,
                    data: Vec::new(),
                    compression: to_wire_compression(compression),
                })
                .map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::BrokenPipe, "upload stopped")
                })?;
        }
        Ok(())
    });
    tokio::time::timeout(UPLOAD_ATTEMPT, upload).await?
}

pub async fn download_cached(
    client: &mut ArtifactServiceClient<Channel>,
    token: &Token,
    store: Store,
    expected: StoredDescriptor,
    compression: StoredCompression,
    activity: &Activity,
) -> Result<(mesh_artifact::Pin, bool)> {
    let writer = tokio::task::spawn_blocking({
        let store = store.clone();
        let expected = expected.clone();
        move || store.begin(expected)
    })
    .await??;
    if writer.is_complete() {
        return Ok((
            tokio::task::spawn_blocking(move || writer.finish_pinned()).await??,
            true,
        ));
    }
    let offset = writer.offset();
    let remaining = expected.size - offset;
    activity.bytes.fetch_add(remaining, Ordering::Relaxed);
    activity.count.fetch_add(1, Ordering::Relaxed);
    let _active = ActiveDownload(activity, remaining);
    let request = ArtifactReadRequest {
        digest: expected.digest.to_string(),
        offset,
        chunk_size: CHUNK_SIZE as u32,
        compression: to_wire_compression(compression),
    };
    let mut stream = tokio::time::timeout(
        TRANSFER_IDLE,
        client.download(authenticated(token, request)),
    )
    .await??
    .into_inner();
    let (sender, mut receiver) = mpsc::channel::<ArtifactChunk>(4);
    let consumer = tokio::task::spawn_blocking(move || -> Result<mesh_artifact::Pin> {
        let mut writer = writer;
        while let Some(chunk) = receiver.blocking_recv() {
            let compression = from_wire_compression(chunk.compression)?;
            writer.write_chunk_limited(chunk.offset, &chunk.data, compression, CHUNK_SIZE)?;
        }
        Ok(writer.finish_pinned()?)
    });
    while let Some(chunk) = tokio::time::timeout(TRANSFER_IDLE, stream.message()).await?? {
        if let Some(descriptor) = chunk.artifact.as_ref() {
            let remote = from_wire_descriptor(descriptor)?;
            ensure!(
                remote.digest == expected.digest && remote.size == expected.size,
                "controller returned a different artifact descriptor"
            );
        }
        activity
            .received
            .fetch_add(chunk.data.len() as u64, Ordering::Relaxed);
        sender
            .send(chunk)
            .await
            .context("artifact cache writer stopped")?;
    }
    drop(sender);
    Ok((consumer.await??, false))
}

pub async fn download_file(
    client: &mut ArtifactServiceClient<Channel>,
    token: &Token,
    digest: Digest,
    destination: &Path,
    compression: StoredCompression,
) -> Result<StoredDescriptor> {
    let status = rpc(client.status(authenticated(
        token,
        ArtifactRequest {
            digest: digest.to_string(),
        },
    )))
    .await?;
    ensure!(
        status.complete,
        "artifact is not complete on the controller"
    );
    let expected = from_wire_descriptor(
        status
            .artifact
            .as_ref()
            .context("artifact descriptor is missing")?,
    )?;
    let mut partial_name = destination.as_os_str().to_owned();
    partial_name.push(format!(".{}.mesh-partial", hex::encode(digest.as_bytes())));
    let partial = PathBuf::from(partial_name);
    let (mut file, offset) = tokio::task::spawn_blocking({
        let partial = partial.clone();
        move || -> std::io::Result<(File, u64)> {
            if let Some(parent) = partial.parent().filter(|p| !p.as_os_str().is_empty()) {
                fs::create_dir_all(parent)?;
            }
            let mut file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                .mode(0o600)
                .open(partial)?;
            // SAFETY: the File owns the descriptor throughout the advisory lock.
            if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
                return Err(std::io::Error::last_os_error());
            }
            let metadata = file.metadata()?;
            use std::os::unix::fs::MetadataExt;
            if !metadata.is_file() || metadata.nlink() != 1 {
                return Err(std::io::Error::other(
                    "download partial must be a regular, single-link file",
                ));
            }
            let mut offset = metadata.len();
            if offset > expected.size {
                file.set_len(0)?;
                offset = 0;
            }
            file.seek(SeekFrom::Start(offset))?;
            Ok((file, offset))
        }
    })
    .await??;
    let request = ArtifactReadRequest {
        digest: digest.to_string(),
        offset,
        chunk_size: CHUNK_SIZE as u32,
        compression: to_wire_compression(compression),
    };
    let mut stream = tokio::time::timeout(
        TRANSFER_IDLE,
        client.download(authenticated(token, request)),
    )
    .await??
    .into_inner();
    let (sender, mut receiver) = mpsc::channel::<ArtifactChunk>(4);
    let consumer = tokio::task::spawn_blocking(move || -> Result<File> {
        let mut position = offset;
        while let Some(chunk) = receiver.blocking_recv() {
            ensure!(chunk.offset == position, "download chunk offset mismatch");
            let decoded =
                from_wire_compression(chunk.compression)?.decode(&chunk.data, CHUNK_SIZE)?;
            ensure!(
                decoded.len() as u64 <= expected.size.saturating_sub(position),
                "download exceeds declared size"
            );
            file.write_all(&decoded)?;
            position = position.saturating_add(decoded.len() as u64);
        }
        ensure!(
            position == expected.size,
            "download ended before the declared size"
        );
        file.sync_all()?;
        file.seek(SeekFrom::Start(0))?;
        let (actual, size) = Digest::hash_reader(&mut file)?;
        if actual != expected.digest || size != expected.size {
            file.set_len(0)?;
            file.sync_all()?;
            anyhow::bail!("download failed integrity verification");
        }
        Ok(file)
    });
    while let Some(chunk) = tokio::time::timeout(TRANSFER_IDLE, stream.message()).await?? {
        sender
            .send(chunk)
            .await
            .context("artifact file writer stopped")?;
    }
    drop(sender);
    let file = consumer.await??;
    tokio::task::spawn_blocking({
        let partial = partial.clone();
        let destination = destination.to_path_buf();
        move || {
            fs::rename(partial, &destination)?;
            drop(file);
            let parent = destination
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            File::open(parent)?.sync_all()
        }
    })
    .await??;
    Ok(expected)
}

pub fn to_wire_inventory(inventory: mesh_artifact::Inventory) -> ArtifactCacheInventory {
    ArtifactCacheInventory {
        capacity_bytes: inventory.capacity_bytes,
        used_bytes: inventory.used_bytes,
        pinned_bytes: inventory.pinned_bytes,
        artifacts: inventory
            .artifacts
            .iter()
            .take(1024)
            .map(to_wire_descriptor)
            .collect(),
        bytes_read: inventory.metrics.bytes_read,
        bytes_written: inventory.metrics.bytes_written,
        cache_hits: inventory.metrics.cache_hits,
        cache_misses: inventory.metrics.cache_misses,
        evictions: inventory.metrics.evictions,
        integrity_failures: inventory.metrics.integrity_failures,
        active_transfers: 0,
        network_bytes_sent: 0,
        network_bytes_received: 0,
        ..Default::default()
    }
}

pub fn from_wire_descriptor(descriptor: &ArtifactDescriptor) -> Result<StoredDescriptor> {
    let digest = descriptor.digest.parse().map_err(anyhow::Error::msg)?;
    let kind = match ArtifactKind::try_from(descriptor.kind).unwrap_or_default() {
        ArtifactKind::Input => StoredKind::Input,
        ArtifactKind::Output => StoredKind::Output,
        ArtifactKind::DirectoryManifest => StoredKind::DirectoryManifest,
        ArtifactKind::Executable => StoredKind::Executable,
        ArtifactKind::WorkflowMetadata => StoredKind::WorkflowMetadata,
        ArtifactKind::Checkpoint => StoredKind::Checkpoint,
        ArtifactKind::TaskResultManifest => StoredKind::TaskResultManifest,
        ArtifactKind::Unspecified => anyhow::bail!("artifact kind is required"),
    };
    Ok(StoredDescriptor {
        digest,
        size: descriptor.size,
        kind,
    })
}

pub fn to_wire_descriptor(descriptor: &StoredDescriptor) -> ArtifactDescriptor {
    let kind = kind_to_wire(descriptor.kind);
    ArtifactDescriptor {
        digest: descriptor.digest.to_string(),
        size: descriptor.size,
        kind,
    }
}

pub fn kind_to_wire(kind: StoredKind) -> i32 {
    let kind = match kind {
        StoredKind::Input => ArtifactKind::Input,
        StoredKind::Output => ArtifactKind::Output,
        StoredKind::DirectoryManifest => ArtifactKind::DirectoryManifest,
        StoredKind::Executable => ArtifactKind::Executable,
        StoredKind::WorkflowMetadata => ArtifactKind::WorkflowMetadata,
        StoredKind::Checkpoint => ArtifactKind::Checkpoint,
        StoredKind::TaskResultManifest => ArtifactKind::TaskResultManifest,
    };
    kind as i32
}

async fn remote_offset(
    client: &mut ArtifactServiceClient<Channel>,
    token: &Token,
    expected: &StoredDescriptor,
) -> Result<(u64, bool)> {
    let status = rpc(client.status(authenticated(
        token,
        ArtifactRequest {
            digest: expected.digest.to_string(),
        },
    )))
    .await?;
    if status.complete {
        let remote = from_wire_descriptor(
            status
                .artifact
                .as_ref()
                .context("complete artifact is missing a descriptor")?,
        )?;
        ensure!(
            remote.digest == expected.digest && remote.size == expected.size,
            "remote artifact descriptor mismatch"
        );
        return Ok((expected.size, true));
    }
    ensure!(
        status.committed_size <= expected.size,
        "remote partial exceeds artifact size"
    );
    Ok((status.committed_size, false))
}

async fn upload_stream(
    client: &mut ArtifactServiceClient<Channel>,
    token: &Token,
    descriptor: StoredDescriptor,
    producer: impl FnOnce(mpsc::Sender<ArtifactChunk>) -> std::io::Result<()> + Send + 'static,
) -> Result<ArtifactDescriptor> {
    let (sender, receiver) = mpsc::channel(4);
    let producing = tokio::task::spawn_blocking(move || producer(sender));
    let request = authenticated(token, ReceiverStream::new(receiver));
    let uploaded = client.upload(request).await;
    if let Err(error) = producing.await? {
        if error.kind() != std::io::ErrorKind::BrokenPipe {
            return Err(error.into());
        }
    }
    let actual = from_wire_descriptor(&uploaded?.into_inner())?;
    ensure!(
        actual.digest == descriptor.digest && actual.size == descriptor.size,
        "controller committed a different artifact"
    );
    Ok(to_wire_descriptor(&descriptor))
}

fn produce_reader(
    reader: &mut impl Read,
    expected: &StoredDescriptor,
    mut offset: u64,
    compression: StoredCompression,
    sender: mpsc::Sender<ArtifactChunk>,
) -> std::io::Result<()> {
    let mut bytes = vec![0; CHUNK_SIZE];
    let mut first = true;
    while offset < expected.size {
        let limit = (expected.size - offset).min(CHUNK_SIZE as u64) as usize;
        let count = reader.read(&mut bytes[..limit])?;
        if count == 0 {
            break;
        }
        let data = compression.encode(&bytes[..count]);
        sender
            .blocking_send(ArtifactChunk {
                artifact: first.then(|| to_wire_descriptor(expected)),
                offset,
                data,
                compression: to_wire_compression(compression),
            })
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "upload stopped"))?;
        first = false;
        offset = offset.saturating_add(count as u64);
    }
    if first {
        sender
            .blocking_send(ArtifactChunk {
                artifact: Some(to_wire_descriptor(expected)),
                offset,
                data: Vec::new(),
                compression: to_wire_compression(compression),
            })
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::BrokenPipe, "upload stopped"))?;
    }
    Ok(())
}

fn to_wire_compression(compression: StoredCompression) -> i32 {
    match compression {
        StoredCompression::None => ArtifactCompression::None as i32,
        StoredCompression::Rle => ArtifactCompression::Rle as i32,
    }
}

fn from_wire_compression(compression: i32) -> Result<StoredCompression> {
    Ok(match ArtifactCompression::try_from(compression)? {
        ArtifactCompression::None => StoredCompression::None,
        ArtifactCompression::Rle => StoredCompression::Rle,
    })
}

#[derive(Default)]
struct LocalTree {
    files: Vec<(PathBuf, PathBuf, bool)>,
    directories: Vec<PathBuf>,
}

fn scan_directory(directory: &Path) -> Result<LocalTree> {
    ensure!(
        fs::symlink_metadata(directory)?.is_dir(),
        "directory input must not be a symbolic link"
    );
    let mut pending = vec![(directory.to_path_buf(), PathBuf::new())];
    let mut tree = LocalTree::default();
    while let Some((absolute, relative)) = pending.pop() {
        let mut children = fs::read_dir(&absolute)?.collect::<std::io::Result<Vec<_>>>()?;
        children.sort_by_key(fs::DirEntry::file_name);
        for child in children.into_iter().rev() {
            let child_relative = relative.join(child.file_name());
            mesh_artifact::validate_relative(&child_relative)?;
            ensure!(
                tree.directories.len() + tree.files.len() < 100_000,
                "directory input exceeds entry limit"
            );
            let metadata = fs::symlink_metadata(child.path())?;
            ensure!(
                !metadata.file_type().is_symlink(),
                "directory inputs must not contain symbolic links"
            );
            if metadata.is_dir() {
                tree.directories.push(child_relative.clone());
                pending.push((child.path(), child_relative));
            } else if metadata.is_file() {
                tree.files.push((
                    child.path(),
                    child_relative,
                    metadata.permissions().mode() & 0o111 != 0,
                ));
            } else {
                anyhow::bail!("directory inputs may contain only regular files and directories");
            }
        }
    }
    tree.files.sort_by(|a, b| a.1.cmp(&b.1));
    tree.directories.sort();
    Ok(tree)
}
