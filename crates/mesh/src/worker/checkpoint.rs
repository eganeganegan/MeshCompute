use std::{path::PathBuf, sync::Arc, time::Duration};

use anyhow::Result;
use mesh_artifact::{InputSpec, StagingArea, Store as ArtifactStore};
use mesh_protocol::v1::{
    Checkpoint, CheckpointPolicy, FailureClass, PublishCheckpointRequest,
    worker_service_client::WorkerServiceClient,
};
use tokio::{sync::watch, time::sleep};
use tonic::transport::Channel;

use super::{Deadline, Transfer, retry_transfer, transfer_failure, verification_rpc};
use crate::{artifact_transfer, authenticated};

pub(super) async fn resume_from_checkpoint(
    mut staging: StagingArea,
    policy: &CheckpointPolicy,
    candidates: &[Checkpoint],
    transfer: &Transfer,
    lease: &watch::Receiver<Option<Deadline>>,
) -> Result<(StagingArea, Option<String>)> {
    for checkpoint in candidates {
        let Some(artifact) = &checkpoint.artifact else {
            continue;
        };
        let descriptor = artifact_transfer::from_wire_descriptor(artifact)?;
        let _pin = match transfer.download(descriptor.clone(), lease).await {
            Ok((pin, _)) => pin,
            Err(error) if transfer_failure(&error) == FailureClass::Integrity => {
                tracing::warn!(
                    "mesh worker: skipping unavailable checkpoint {}: {error:#}",
                    descriptor.digest
                );
                continue;
            }
            Err(error) => return Err(error),
        };
        let target = policy.path.clone().into();
        let (area, checked) = tokio::task::spawn_blocking(move || {
            let checked = staging.stage(&InputSpec {
                digest: descriptor.digest,
                target,
                executable: false,
                directory: false,
            });
            (staging, checked)
        })
        .await?;
        staging = area;
        match checked {
            Ok(()) => return Ok((staging, Some(artifact.digest.clone()))),
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::InvalidData | std::io::ErrorKind::NotFound
                ) =>
            {
                tracing::warn!(
                    "mesh worker: skipping invalid checkpoint {}: {error}",
                    artifact.digest
                );
            }
            Err(error) => return Err(error.into()),
        }
    }
    Ok((staging, None))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn publish_checkpoints(
    policy: CheckpointPolicy,
    mut request: PublishCheckpointRequest,
    mut latest: Option<String>,
    staging: Arc<StagingArea>,
    transfer: &Transfer,
    control: WorkerServiceClient<Channel>,
    lease: &watch::Receiver<Option<Deadline>>,
) {
    let delay = Duration::from_millis(policy.interval_ms.into());
    let mut last_generation = None;
    loop {
        sleep(delay).await;
        if lease.borrow().is_none_or(Deadline::expired) {
            continue;
        }
        let snapshot = tokio::task::spawn_blocking({
            let staging = staging.clone();
            let root = transfer.cache.root().join("work");
            let path = PathBuf::from(&policy.path);
            move || -> std::io::Result<_> {
                let file = staging.open_checkpoint(&path)?;
                let generation = file.generation();
                if last_generation == Some(generation) {
                    return Ok(None);
                }
                let temporary = tempfile::tempdir_in(root)?;
                let store = ArtifactStore::open(temporary.path(), None)?;
                let descriptor = file.snapshot(&store)?;
                Ok(Some((temporary, store, descriptor, generation)))
            }
        })
        .await;
        let (_temporary, store, descriptor, generation) = match snapshot {
            Ok(Ok(Some(snapshot))) => snapshot,
            Ok(Ok(None)) => continue,
            Ok(Err(error)) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Ok(Err(error)) => {
                tracing::warn!("mesh worker: checkpoint discovery: {error}");
                continue;
            }
            Err(error) => {
                tracing::warn!("mesh worker: checkpoint discovery task: {error}");
                continue;
            }
        };
        if latest.as_deref() == Some(&descriptor.digest.to_string()) {
            last_generation = Some(generation);
            continue;
        }
        let artifact = match transfer.publish(store, descriptor, lease).await {
            Ok(artifact) => artifact,
            Err(error) => {
                tracing::warn!("mesh worker: checkpoint upload: {error:#}");
                continue;
            }
        };
        request.sequence += 1;
        request.artifact = Some(artifact.clone());
        let published = retry_transfer(lease.clone(), || {
            let mut control = control.clone();
            let request = authenticated(&transfer.token, request.clone());
            async move { Ok(verification_rpc(control.publish_checkpoint(request)).await?) }
        })
        .await;
        match published {
            Ok(_) => {
                last_generation = Some(generation);
                latest = Some(artifact.digest);
            }
            Err(error) => tracing::warn!("mesh worker: checkpoint publication: {error:#}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Token;
    use mesh_protocol::v1::artifact_service_client::ArtifactServiceClient;
    use std::fs;
    use tokio::time::Instant;

    #[tokio::test]
    async fn skips_a_corrupt_cached_checkpoint_and_stages_an_older_generation() {
        let directory = tempfile::tempdir().unwrap();
        let cache = ArtifactStore::open(directory.path(), Some(1 << 20)).unwrap();
        let old = cache
            .ingest_bytes(b"one\n", mesh_artifact::ArtifactKind::Checkpoint)
            .unwrap();
        let new = cache
            .ingest_bytes(b"two\n", mesh_artifact::ArtifactKind::Checkpoint)
            .unwrap();
        let digest = hex::encode(new.digest.as_bytes());
        fs::write(
            cache.root().join("objects").join(&digest[..2]).join(digest),
            b"bad\n",
        )
        .unwrap();
        let policy = CheckpointPolicy {
            path: "restart.bin".into(),
            ..Default::default()
        };
        let candidates = [new, old.clone()].map(|descriptor| Checkpoint {
            artifact: Some(artifact_transfer::to_wire_descriptor(&descriptor)),
            ..Default::default()
        });
        let transport = crate::channel("http://127.0.0.1:1", None).await.unwrap();
        let staging = StagingArea::create(cache.clone(), "checkpoint-test").unwrap();
        let transfer = Transfer {
            cache,
            artifacts: ArtifactServiceClient::new(transport),
            token: Token::parse(&"ab".repeat(32)).unwrap(),
            compression: mesh_artifact::Compression::None,
            activity: Arc::default(),
        };
        let (_deadline, lease) = watch::channel(Some(Deadline::new(
            Instant::now(),
            std::time::SystemTime::now(),
            Duration::from_secs(4),
        )));
        let (staging, recovered) =
            resume_from_checkpoint(staging, &policy, &candidates, &transfer, &lease)
                .await
                .unwrap();
        assert_eq!(recovered, Some(old.digest.to_string()));
        assert_eq!(
            fs::read(staging.path().join(policy.path)).unwrap(),
            b"one\n"
        );
    }
}
