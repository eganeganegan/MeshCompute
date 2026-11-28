use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    path::{Component, Path, PathBuf},
};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest as _, Sha256};

use crate::spec::{Task, Workflow};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WorkflowPlan {
    pub workflow: Workflow,
    pub workflow_hash: String,
    pub source_directory: PathBuf,
    pub tasks: BTreeMap<String, PlannedTask>,
    pub topological_order: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PlannedTask {
    pub id: String,
    pub task_id: String,
    pub parameters: BTreeMap<String, Value>,
    pub dependencies: BTreeSet<String>,
    pub inputs: BTreeMap<String, InputBinding>,
    pub gather: Option<GatherBinding>,
    pub enabled: bool,
    pub definition: Task,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "kebab-case")]
pub enum InputBinding {
    Workflow { artifact: String },
    Task { task: String, output: String },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GatherBinding {
    pub tasks: Vec<String>,
    pub output: String,
    pub into: String,
}

impl WorkflowPlan {
    pub fn build(workflow: Workflow, source_path: &Path) -> Result<Self> {
        validate_workflow_shape(&workflow)?;
        let bytes = serde_json::to_vec(&workflow).context("serializing canonical workflow")?;
        let workflow_hash = format!("sha256:{}", hex::encode(Sha256::digest(bytes)));
        let source_directory = source_path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."))
            .canonicalize()
            .with_context(|| {
                format!("resolving workflow directory for {}", source_path.display())
            })?;

        let mut expanded = BTreeMap::<String, Vec<(String, BTreeMap<String, Value>)>>::new();
        for (task_id, task) in &workflow.tasks {
            let parameter_sets = expand_parameters(task)?;
            let instances = parameter_sets
                .into_iter()
                .enumerate()
                .map(|(index, parameters)| {
                    let id = if parameters.is_empty() {
                        task_id.clone()
                    } else {
                        format!("{task_id}[{index}]")
                    };
                    (id, parameters)
                })
                .collect();
            expanded.insert(task_id.clone(), instances);
        }

        let mut tasks = BTreeMap::new();
        for (task_id, definition) in &workflow.tasks {
            for (id, parameters) in &expanded[task_id] {
                let mut dependencies = BTreeSet::new();
                for dependency in &definition.dependencies {
                    dependencies.extend(matching_instances(&expanded[dependency], parameters));
                }

                let mut inputs = BTreeMap::new();
                for (destination, reference) in &definition.inputs {
                    let binding = parse_input_binding(reference)?;
                    let binding = match binding {
                        InputBinding::Workflow { artifact } => {
                            ensure!(
                                workflow.inputs.contains_key(&artifact),
                                "task {task_id:?} references missing workflow input {artifact:?}"
                            );
                            InputBinding::Workflow { artifact }
                        }
                        InputBinding::Task { task, output } => {
                            let source = workflow.tasks.get(&task).with_context(|| {
                                format!("task {task_id:?} references missing task {task:?}")
                            })?;
                            ensure!(
                                source.outputs.contains_key(&output),
                                "task {task_id:?} references missing output {output:?} on {task:?}"
                            );
                            let matches = matching_instances(&expanded[&task], parameters);
                            ensure!(
                                matches.len() == 1,
                                "task {task_id:?} input {reference:?} resolves to {} instances; use gather",
                                matches.len()
                            );
                            let source_id = matches.into_iter().next().expect("one match");
                            dependencies.insert(source_id.clone());
                            InputBinding::Task {
                                task: source_id,
                                output,
                            }
                        }
                    };
                    inputs.insert(destination.clone(), binding);
                }

                let gather = definition
                    .gather
                    .as_ref()
                    .map(|gather| {
                        let source = &workflow.tasks[&gather.task];
                        ensure!(
                            source.outputs.contains_key(&gather.output),
                            "task {task_id:?} gathers missing output {:?} on {:?}",
                            gather.output,
                            gather.task
                        );
                        let source_ids = expanded[&gather.task]
                            .iter()
                            .map(|(id, _)| id.clone())
                            .collect::<Vec<_>>();
                        dependencies.extend(source_ids.iter().cloned());
                        Ok(GatherBinding {
                            tasks: source_ids,
                            output: gather.output.clone(),
                            into: gather.into.clone(),
                        })
                    })
                    .transpose()?;

                let enabled = definition.when.as_ref().is_none_or(|condition| {
                    parameters
                        .get(&condition.parameter)
                        .or_else(|| workflow.parameters.get(&condition.parameter))
                        == Some(&condition.equals)
                });
                tasks.insert(
                    id.clone(),
                    PlannedTask {
                        id: id.clone(),
                        task_id: task_id.clone(),
                        parameters: parameters.clone(),
                        dependencies,
                        inputs,
                        gather,
                        enabled,
                        definition: definition.clone(),
                    },
                );
            }
        }
        let mut directories = BTreeMap::new();
        for id in tasks.keys() {
            let directory = crate::engine::safe_id(id).to_ascii_lowercase();
            if let Some(previous) = directories.insert(directory, id) {
                bail!("task instances {previous:?} and {id:?} collide on disk");
            }
        }
        let topological_order = topological_order(&tasks)?;
        Ok(Self {
            workflow,
            workflow_hash,
            source_directory,
            tasks,
            topological_order,
        })
    }
}

fn validate_workflow_shape(workflow: &Workflow) -> Result<()> {
    ensure!(
        workflow.version == "1",
        "unsupported workflow version {:?}; expected \"1\"",
        workflow.version
    );
    ensure!(!workflow.name.is_empty(), "workflow name is empty");
    validate_identifier("workflow", &workflow.name)?;
    ensure!(
        !workflow.tasks.is_empty(),
        "workflow must contain at least one task"
    );
    for (name, input) in &workflow.inputs {
        validate_identifier("input", name)?;
        ensure!(
            !input.path.is_empty(),
            "workflow input {name:?} has an empty path"
        );
        if let Some(digest) = &input.digest {
            validate_digest(digest).with_context(|| format!("workflow input {name:?}"))?;
        }
    }
    for (task_id, task) in &workflow.tasks {
        validate_identifier("task", task_id)?;
        ensure!(!task.command.is_empty(), "task {task_id:?} has no command");
        ensure!(
            task.command.iter().all(|part| !part.is_empty()),
            "task {task_id:?} has an empty command argument"
        );
        ensure!(
            (1..=100).contains(&task.retry.max_attempts),
            "task {task_id:?} max_attempts must be between 1 and 100"
        );
        ensure!(
            task.retry.initial_backoff_ms <= task.retry.max_backoff_ms,
            "task {task_id:?} retry backoff is inverted"
        );
        for dependency in &task.dependencies {
            ensure!(
                workflow.tasks.contains_key(dependency),
                "task {task_id:?} has missing dependency {dependency:?}"
            );
            ensure!(dependency != task_id, "task {task_id:?} depends on itself");
        }
        for destination in task.inputs.keys() {
            validate_relative(destination)
                .with_context(|| format!("task {task_id:?} input destination"))?;
        }
        for (name, output) in &task.outputs {
            validate_identifier("output", name)?;
            validate_relative(output).with_context(|| format!("task {task_id:?} output"))?;
        }
        if let Some(scatter) = &task.scatter {
            validate_identifier("scatter parameter", &scatter.parameter)?;
            ensure!(
                !scatter.values.is_empty(),
                "task {task_id:?} scatter has no values"
            );
        }
        for (parameter, values) in &task.sweep {
            validate_identifier("sweep parameter", parameter)?;
            ensure!(
                !values.is_empty(),
                "task {task_id:?} sweep {parameter:?} has no values"
            );
        }
        if let Some(gather) = &task.gather {
            ensure!(
                workflow.tasks.contains_key(&gather.task),
                "task {task_id:?} gathers missing task {:?}",
                gather.task
            );
            validate_relative(&gather.into)
                .with_context(|| format!("task {task_id:?} gather destination"))?;
        }
        if let Some(checkpoint) = &task.checkpoint {
            validate_relative(&checkpoint.path)
                .with_context(|| format!("task {task_id:?} checkpoint"))?;
            ensure!(
                !checkpoint.format.is_empty(),
                "task {task_id:?} checkpoint format is empty"
            );
        }
        if task.cache.enabled {
            ensure!(
                task.cache.deterministic,
                "task {task_id:?} enables caching without deterministic: true"
            );
            ensure!(
                task.executable_version
                    .as_ref()
                    .is_some_and(|value| !value.is_empty()),
                "task {task_id:?} enables caching without executable_version"
            );
        }
        if !task.backend.allowed.is_empty() {
            ensure!(
                task.backend.allowed.contains("native"),
                "task {task_id:?} cannot use the available native backend"
            );
        }
    }

    // Detect cycles on base tasks early so diagnostics use human-authored IDs.
    let mut indegree = workflow
        .tasks
        .keys()
        .map(|id| (id.clone(), 0usize))
        .collect::<BTreeMap<_, _>>();
    let mut dependants = BTreeMap::<String, Vec<String>>::new();
    for (id, task) in &workflow.tasks {
        let mut edges = task.dependencies.iter().cloned().collect::<BTreeSet<_>>();
        for reference in task.inputs.values() {
            if let InputBinding::Task { task, .. } = parse_input_binding(reference)? {
                edges.insert(task);
            }
        }
        if let Some(gather) = &task.gather {
            edges.insert(gather.task.clone());
        }
        indegree.insert(id.clone(), edges.len());
        for dependency in edges {
            dependants.entry(dependency).or_default().push(id.clone());
        }
    }
    let mut queue = indegree
        .iter()
        .filter(|(_, degree)| **degree == 0)
        .map(|(id, _)| id.clone())
        .collect::<VecDeque<_>>();
    let mut count = 0;
    while let Some(id) = queue.pop_front() {
        count += 1;
        for dependant in dependants.get(&id).into_iter().flatten() {
            let degree = indegree.get_mut(dependant).expect("known task");
            *degree -= 1;
            if *degree == 0 {
                queue.push_back(dependant.clone());
            }
        }
    }
    ensure!(
        count == workflow.tasks.len(),
        "workflow contains a dependency cycle"
    );
    Ok(())
}

fn expand_parameters(task: &Task) -> Result<Vec<BTreeMap<String, Value>>> {
    let mut dimensions = task
        .sweep
        .iter()
        .map(|(name, values)| (name.clone(), values.clone()))
        .collect::<Vec<_>>();
    if let Some(scatter) = &task.scatter {
        ensure!(
            !task.sweep.contains_key(&scatter.parameter),
            "scatter parameter {:?} is also a sweep parameter",
            scatter.parameter
        );
        dimensions.push((scatter.parameter.clone(), scatter.values.clone()));
    }
    dimensions.sort_by(|left, right| left.0.cmp(&right.0));
    let mut combinations = vec![BTreeMap::new()];
    for (name, values) in dimensions {
        let mut next = Vec::with_capacity(combinations.len().saturating_mul(values.len()));
        for combination in combinations {
            for value in &values {
                let mut expanded = combination.clone();
                expanded.insert(name.clone(), value.clone());
                next.push(expanded);
            }
        }
        combinations = next;
    }
    Ok(combinations)
}

fn matching_instances(
    instances: &[(String, BTreeMap<String, Value>)],
    consumer_parameters: &BTreeMap<String, Value>,
) -> Vec<String> {
    let matches = instances
        .iter()
        .filter(|(_, source_parameters)| {
            let shared = source_parameters
                .keys()
                .filter(|key| consumer_parameters.contains_key(*key))
                .count();
            shared > 0
                && source_parameters.iter().all(|(key, value)| {
                    consumer_parameters
                        .get(key)
                        .is_none_or(|candidate| candidate == value)
                })
        })
        .map(|(id, _)| id.clone())
        .collect::<Vec<_>>();
    if matches.is_empty() {
        instances.iter().map(|(id, _)| id.clone()).collect()
    } else {
        matches
    }
}

fn parse_input_binding(reference: &str) -> Result<InputBinding> {
    let parts = reference.split(':').collect::<Vec<_>>();
    match parts.as_slice() {
        ["workflow", artifact] if !artifact.is_empty() => Ok(InputBinding::Workflow {
            artifact: (*artifact).to_owned(),
        }),
        ["task", task, output] if !task.is_empty() && !output.is_empty() => {
            Ok(InputBinding::Task {
                task: (*task).to_owned(),
                output: (*output).to_owned(),
            })
        }
        _ => bail!(
            "invalid input reference {reference:?}; expected workflow:NAME or task:TASK:OUTPUT"
        ),
    }
}

fn topological_order(tasks: &BTreeMap<String, PlannedTask>) -> Result<Vec<String>> {
    let mut indegree = tasks
        .iter()
        .map(|(id, task)| (id.clone(), task.dependencies.len()))
        .collect::<BTreeMap<_, _>>();
    let mut dependants = BTreeMap::<String, Vec<String>>::new();
    for (id, task) in tasks {
        for dependency in &task.dependencies {
            ensure!(
                tasks.contains_key(dependency),
                "planned task {id:?} has missing dependency {dependency:?}"
            );
            dependants
                .entry(dependency.clone())
                .or_default()
                .push(id.clone());
        }
    }
    let mut queue = indegree
        .iter()
        .filter(|(_, degree)| **degree == 0)
        .map(|(id, _)| id.clone())
        .collect::<VecDeque<_>>();
    let mut order = Vec::with_capacity(tasks.len());
    while let Some(id) = queue.pop_front() {
        order.push(id.clone());
        for dependant in dependants.get(&id).into_iter().flatten() {
            let degree = indegree.get_mut(dependant).expect("known task");
            *degree -= 1;
            if *degree == 0 {
                queue.push_back(dependant.clone());
            }
        }
    }
    ensure!(
        order.len() == tasks.len(),
        "expanded workflow contains a dependency cycle"
    );
    Ok(order)
}

fn validate_identifier(kind: &str, value: &str) -> Result<()> {
    ensure!(
        !value.is_empty() && !matches!(value, "." | ".."),
        "invalid {kind} identifier {value:?}"
    );
    ensure!(
        value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')),
        "invalid {kind} identifier {value:?}"
    );
    Ok(())
}

pub(crate) fn validate_relative(value: &str) -> Result<()> {
    let path = Path::new(value);
    ensure!(
        !value.is_empty() && !path.is_absolute(),
        "path must be non-empty and relative: {value:?}"
    );
    ensure!(
        path.components()
            .all(|component| matches!(component, Component::Normal(_))),
        "path may not contain traversal or special components: {value:?}"
    );
    Ok(())
}

fn validate_digest(value: &str) -> Result<()> {
    let hex = value
        .strip_prefix("sha256:")
        .context("digest must start with sha256:")?;
    ensure!(
        hex.len() == 64 && hex.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "digest must contain 64 hexadecimal characters"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::{CachePolicy, RetryPolicy};

    fn task(dependencies: &[&str]) -> Task {
        Task {
            command: vec!["true".into()],
            executable_version: None,
            seed: None,
            dependencies: dependencies.iter().map(|value| (*value).into()).collect(),
            inputs: BTreeMap::new(),
            outputs: BTreeMap::new(),
            environment: BTreeMap::new(),
            resources: Default::default(),
            backend: Default::default(),
            scatter: None,
            sweep: BTreeMap::new(),
            gather: None,
            when: None,
            retry: RetryPolicy::default(),
            checkpoint: None,
            cache: CachePolicy::default(),
        }
    }

    #[test]
    fn rejects_cycle() {
        let workflow = Workflow {
            version: "1".into(),
            name: "cycle".into(),
            parameters: BTreeMap::new(),
            inputs: BTreeMap::new(),
            tasks: BTreeMap::from([("a".into(), task(&["b"])), ("b".into(), task(&["a"]))]),
        };
        assert!(
            validate_workflow_shape(&workflow)
                .unwrap_err()
                .to_string()
                .contains("cycle")
        );
    }

    #[test]
    fn sweep_is_cartesian() {
        let mut value = task(&[]);
        value.sweep.insert("a".into(), vec![1.into(), 2.into()]);
        value.sweep.insert("b".into(), vec!["x".into(), "y".into()]);
        assert_eq!(expand_parameters(&value).unwrap().len(), 4);
    }
}
