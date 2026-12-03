use std::{
    collections::BTreeMap,
    fs,
    io::{BufWriter, Write},
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::plan::WorkflowPlan;

pub const STATE_FILE: &str = "workflow-state.json";
pub const CANCEL_FILE: &str = "cancel-requested";

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum WorkflowStatus {
    Pending,
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum TaskStatus {
    Pending,
    Ready,
    Running,
    Succeeded,
    Cached,
    Skipped,
    Failed,
    Blocked,
    Cancelled,
}

impl TaskStatus {
    pub fn satisfies_dependency(&self) -> bool {
        matches!(self, Self::Succeeded | Self::Cached | Self::Skipped)
    }

    pub fn is_failure(&self) -> bool {
        matches!(self, Self::Failed | Self::Blocked | Self::Cancelled)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkflowRunState {
    pub state_version: u32,
    pub workflow_name: String,
    pub workflow_hash: String,
    pub status: WorkflowStatus,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub runtime_version: String,
    pub input_artifacts: BTreeMap<String, ArtifactRecord>,
    pub tasks: BTreeMap<String, TaskRunState>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TaskRunState {
    pub status: TaskStatus,
    pub attempts: Vec<AttemptRecord>,
    #[serde(default)]
    pub execution_signature: Option<String>,
    #[serde(default)]
    pub outputs: BTreeMap<String, ArtifactRecord>,
    #[serde(default)]
    pub error: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AttemptRecord {
    pub attempt: u32,
    pub started_at_ms: u64,
    pub finished_at_ms: u64,
    pub exit_code: Option<i32>,
    pub error: Option<String>,
    pub checkpoint: Option<ArtifactRecord>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ArtifactRecord {
    pub path: String,
    pub digest: String,
    pub size: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TaskProvenance {
    pub workflow_definition_hash: String,
    pub input_artifact_hashes: BTreeMap<String, String>,
    pub executable_version: Option<String>,
    pub runtime_version: String,
    pub worker_architecture: String,
    pub selected_backend: String,
    pub random_seed: Option<u64>,
    pub parameters: BTreeMap<String, Value>,
    pub output_artifact_hashes: BTreeMap<String, String>,
    pub execution_signature: String,
}

impl WorkflowRunState {
    pub fn new(plan: &WorkflowPlan) -> Self {
        let now = now_ms();
        Self {
            state_version: 1,
            workflow_name: plan.workflow.name.clone(),
            workflow_hash: plan.workflow_hash.clone(),
            status: WorkflowStatus::Pending,
            created_at_ms: now,
            updated_at_ms: now,
            runtime_version: env!("CARGO_PKG_VERSION").to_owned(),
            input_artifacts: BTreeMap::new(),
            tasks: plan
                .tasks
                .iter()
                .map(|(id, task)| {
                    (
                        id.clone(),
                        TaskRunState {
                            status: if task.enabled {
                                TaskStatus::Pending
                            } else {
                                TaskStatus::Skipped
                            },
                            attempts: Vec::new(),
                            execution_signature: None,
                            outputs: BTreeMap::new(),
                            error: None,
                        },
                    )
                })
                .collect(),
        }
    }

    pub fn load(run_directory: &Path) -> Result<Self> {
        let path = run_directory.join(STATE_FILE);
        let bytes = fs::read(&path).with_context(|| format!("reading {}", path.display()))?;
        let state: Self = serde_json::from_slice(&bytes)
            .with_context(|| format!("parsing {}", path.display()))?;
        ensure!(
            state.state_version == 1,
            "unsupported run state version {}",
            state.state_version
        );
        Ok(state)
    }

    pub fn save(&mut self, run_directory: &Path) -> Result<()> {
        self.updated_at_ms = now_ms();
        fs::create_dir_all(run_directory)
            .with_context(|| format!("creating {}", run_directory.display()))?;
        write_json_atomic(&run_directory.join(STATE_FILE), self)
    }
}

pub(crate) fn write_json_atomic(path: &Path, value: &impl Serialize) -> Result<()> {
    let parent = path.parent().context("JSON file must have a parent")?;
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(fs::Permissions::from_mode(0o666));
    }
    let mut temporary = builder.tempfile_in(parent)?;
    {
        let mut writer = BufWriter::new(temporary.as_file_mut());
        serde_json::to_writer_pretty(&mut writer, value)?;
        writer.write_all(b"\n")?;
        writer.flush()?;
    }
    temporary.as_file().sync_all()?;
    temporary
        .persist(path)
        .with_context(|| format!("publishing {}", path.display()))?;
    Ok(())
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn atomic_json_respects_the_regular_file_creation_mode() {
        let directory = tempfile::tempdir().unwrap();
        let ordinary = directory.path().join("ordinary.json");
        fs::File::create(&ordinary).unwrap();
        let published = directory.path().join("published.json");
        for value in [true, false] {
            write_json_atomic(&published, &value).unwrap();
            assert_eq!(
                published.metadata().unwrap().permissions().mode(),
                ordinary.metadata().unwrap().permissions().mode()
            );
        }
    }
}
