//! General-purpose, versioned DAG workflow planning and execution.

mod engine;
mod plan;
mod ready;
mod spec;
mod state;

pub use engine::{
    RunOptions, execute, execute_with_cancellation, expand as expand_argument,
    request_cancellation, safe_id as safe_task_id,
};
pub use plan::{GatherBinding, InputBinding, PlannedTask, WorkflowPlan};
pub use ready::benchmark_dependencies;
pub use spec::{
    BackendConstraints, CachePolicy, CheckpointPolicy, Condition, Gather, InputArtifact,
    ResourceRequest, RetryPolicy, Scatter, Task, Workflow,
};
pub use state::{
    ArtifactRecord, AttemptRecord, TaskProvenance, TaskRunState, TaskStatus, WorkflowRunState,
    WorkflowStatus,
};

use std::{fs, path::Path};

use anyhow::{Context, Result, bail};

/// Parse a workflow according to the file extension. YAML is the canonical
/// human-readable representation; JSON is accepted because it is valid YAML.
pub fn load_workflow(path: &Path) -> Result<Workflow> {
    let bytes = fs::read(path).with_context(|| format!("reading {}", path.display()))?;
    match path.extension().and_then(|value| value.to_str()) {
        Some("yaml" | "yml" | "json") => serde_yaml::from_slice(&bytes)
            .with_context(|| format!("parsing workflow {}", path.display())),
        Some(extension) => bail!("unsupported workflow extension {extension:?}; use .yaml or .yml"),
        None => bail!("workflow file must have a .yaml or .yml extension"),
    }
}

pub fn validate_workflow(path: &Path) -> Result<WorkflowPlan> {
    let workflow = load_workflow(path)?;
    WorkflowPlan::build(workflow, path)
}
