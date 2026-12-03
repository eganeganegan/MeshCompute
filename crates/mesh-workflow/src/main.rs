use std::{
    collections::BTreeMap,
    env,
    io::Write,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Instant,
};

use anyhow::{Context, Result, bail, ensure};
use mesh_workflow::{
    BackendConstraints, CachePolicy, ResourceRequest, RetryPolicy, RunOptions, Task, Workflow,
    WorkflowPlan, WorkflowRunState, benchmark_dependencies, execute, request_cancellation,
    validate_workflow,
};
use serde_json::json;

const HELP: &str = "Usage:
  mesh-workflow validate WORKFLOW.yaml
  mesh-workflow submit WORKFLOW.yaml --run-dir PATH [--cache-dir PATH] [--max-parallel N]
  mesh-workflow inspect RUN_DIR
  mesh-workflow cancel RUN_DIR
  mesh-workflow visualize WORKFLOW.yaml [--format dot|mermaid]
  mesh-workflow benchmark [--tasks N] [--width N] [--execute]
  mesh-workflow --version";

fn main() -> ExitCode {
    match run() {
        Ok(success) => {
            if success {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            }
        }
        Err(error) => {
            eprintln!("mesh-workflow: {error:#}");
            ExitCode::FAILURE
        }
    }
}

fn run() -> Result<bool> {
    let mut arguments = env::args().skip(1).collect::<Vec<_>>();
    let command = arguments.first().map(String::as_str);
    match command {
        Some("validate") => {
            ensure!(arguments.len() == 2, "validate requires one workflow path");
            let plan = validate_workflow(Path::new(&arguments[1]))?;
            print_json(&json!({
                "valid": true,
                "version": plan.workflow.version,
                "name": plan.workflow.name,
                "workflow_hash": plan.workflow_hash,
                "authored_tasks": plan.workflow.tasks.len(),
                "expanded_tasks": plan.tasks.len(),
                "topological_order": plan.topological_order,
            }))?;
            Ok(true)
        }
        Some("submit") => {
            ensure!(
                arguments.len() >= 4,
                "submit requires WORKFLOW.yaml and --run-dir PATH"
            );
            let workflow = PathBuf::from(arguments[1].clone());
            let run_directory = take_path(&mut arguments, "--run-dir")?
                .context("submit requires --run-dir PATH")?;
            let cache_directory = take_path(&mut arguments, "--cache-dir")?;
            let max_parallel = take_value(&mut arguments, "--max-parallel")?
                .map(|value| value.parse::<usize>().context("invalid --max-parallel"))
                .transpose()?
                .unwrap_or(1);
            ensure!(
                arguments.len() == 2,
                "unexpected submit arguments: {:?}",
                &arguments[2..]
            );
            let plan = validate_workflow(&workflow)?;
            let state = execute_foreground(
                plan,
                RunOptions {
                    run_directory,
                    cache_directory,
                    max_parallel,
                },
            )?;
            print_json(&state)?;
            Ok(state.status == mesh_workflow::WorkflowStatus::Succeeded)
        }
        Some("inspect") => {
            ensure!(arguments.len() == 2, "inspect requires one run directory");
            let state = WorkflowRunState::load(Path::new(&arguments[1]))?;
            print_json(&state)?;
            Ok(true)
        }
        Some("cancel") => {
            ensure!(arguments.len() == 2, "cancel requires one run directory");
            request_cancellation(Path::new(&arguments[1]))?;
            print_json(&json!({"cancellation_requested": true, "run_directory": arguments[1]}))?;
            Ok(true)
        }
        Some("visualize") => {
            ensure!(arguments.len() >= 2, "visualize requires a workflow path");
            let workflow = PathBuf::from(arguments[1].clone());
            let format =
                take_value(&mut arguments, "--format")?.unwrap_or_else(|| "dot".to_owned());
            ensure!(
                arguments.len() == 2,
                "unexpected visualize arguments: {:?}",
                &arguments[2..]
            );
            let plan = validate_workflow(&workflow)?;
            match format.as_str() {
                "dot" => print!("{}", dot(&plan)),
                "mermaid" => print!("{}", mermaid(&plan)),
                _ => bail!("--format must be dot or mermaid"),
            }
            Ok(true)
        }
        Some("benchmark") => benchmark(arguments),
        Some("--version" | "-V") => {
            ensure!(arguments.len() == 1, "--version takes no arguments");
            println!("mesh-workflow {}", env!("CARGO_PKG_VERSION"));
            Ok(true)
        }
        Some("--help" | "-h") | None => {
            println!("{HELP}");
            Ok(true)
        }
        Some(other) => bail!("unknown command {other:?}. See mesh-workflow --help"),
    }
}

fn execute_foreground(plan: WorkflowPlan, options: RunOptions) -> Result<WorkflowRunState> {
    #[cfg(unix)]
    {
        use signal_hook::{
            consts::signal::{SIGINT, SIGTERM},
            flag::register,
        };
        use std::sync::{Arc, atomic::AtomicBool};

        let cancelled = Arc::new(AtomicBool::new(false));
        register(SIGINT, Arc::clone(&cancelled)).context("registering workflow interrupt")?;
        register(SIGTERM, Arc::clone(&cancelled)).context("registering workflow termination")?;
        mesh_workflow::execute_with_cancellation(plan, options, &cancelled)
    }
    #[cfg(not(unix))]
    execute(plan, options)
}

fn benchmark(mut arguments: Vec<String>) -> Result<bool> {
    let measure_execution = arguments
        .iter()
        .position(|argument| argument == "--execute")
        .is_some_and(|index| {
            arguments.remove(index);
            true
        });
    let task_count = take_value(&mut arguments, "--tasks")?
        .map(|value| value.parse::<usize>().context("invalid --tasks"))
        .transpose()?
        .unwrap_or(10_000);
    let width = take_value(&mut arguments, "--width")?
        .map(|value| value.parse::<usize>().context("invalid --width"))
        .transpose()?
        .unwrap_or(100);
    ensure!(
        arguments.len() == 1,
        "unexpected benchmark arguments: {:?}",
        &arguments[1..]
    );
    ensure!(
        (1..=1_000_000).contains(&task_count),
        "--tasks must be between 1 and 1000000"
    );
    ensure!(
        (1..=task_count).contains(&width),
        "--width must be between 1 and task count"
    );
    ensure!(
        !measure_execution || task_count <= 1000,
        "--execute supports up to 1000 tasks"
    );
    let executable = if measure_execution {
        env::current_exe()?
            .into_os_string()
            .into_string()
            .map_err(|_| anyhow::anyhow!("benchmark executable path is not UTF-8"))?
    } else {
        "mesh-workflow".to_owned()
    };
    let workflow = synthetic_workflow(task_count, width, &executable);
    let source = env::current_dir()?.join("synthetic-workflow.yaml");
    let started = Instant::now();
    let plan = WorkflowPlan::build(workflow, &source)?;
    let validation_ns = started.elapsed().as_nanos();
    let started = Instant::now();
    let completed = benchmark_dependencies(&plan);
    let scheduling_ns = started.elapsed().as_nanos();
    ensure!(completed == task_count, "synthetic benchmark stalled");
    let edges = plan
        .tasks
        .values()
        .map(|task| task.dependencies.len())
        .sum::<usize>();
    let execution_parallelism = width.min(8);
    let execution_ns = if measure_execution {
        let directory = tempfile::tempdir()?;
        let mut options = RunOptions::new(directory.path().to_owned());
        options.max_parallel = execution_parallelism;
        let started = Instant::now();
        let state = execute(plan, options)?;
        let elapsed = started.elapsed().as_nanos();
        ensure!(
            state.status == mesh_workflow::WorkflowStatus::Succeeded,
            "synthetic execution failed"
        );
        Some(elapsed)
    } else {
        None
    };
    print_json(&json!({
        "benchmark_version": 2,
        "runtime_version": env!("CARGO_PKG_VERSION"),
        "os": env::consts::OS,
        "architecture": env::consts::ARCH,
        "tasks": task_count,
        "width": width,
        "edges": edges,
        "validation_and_expansion_ns": validation_ns,
        "dependency_scheduling_ns": scheduling_ns,
        "execution_ns": execution_ns,
        "execution_parallelism": measure_execution.then_some(execution_parallelism),
        "tasks_per_scheduling_second": if scheduling_ns == 0 { 0.0 } else { task_count as f64 * 1_000_000_000.0 / scheduling_ns as f64 },
    }))?;
    Ok(true)
}

fn synthetic_workflow(task_count: usize, width: usize, executable: &str) -> Workflow {
    let mut tasks = BTreeMap::new();
    for index in 0..task_count {
        let dependencies = if index < width {
            Vec::new()
        } else {
            vec![format!("task-{}", index - width)]
        };
        tasks.insert(
            format!("task-{index}"),
            Task {
                command: vec![executable.into(), "--version".into()],
                executable_version: None,
                seed: None,
                dependencies,
                inputs: BTreeMap::new(),
                outputs: BTreeMap::new(),
                environment: BTreeMap::new(),
                resources: ResourceRequest::default(),
                backend: BackendConstraints::default(),
                scatter: None,
                sweep: BTreeMap::new(),
                gather: None,
                when: None,
                retry: RetryPolicy::default(),
                checkpoint: None,
                cache: CachePolicy::default(),
            },
        );
    }
    Workflow {
        version: "1".into(),
        name: "scheduler-benchmark".into(),
        parameters: BTreeMap::new(),
        inputs: BTreeMap::new(),
        tasks,
    }
}

fn dot(plan: &WorkflowPlan) -> String {
    let mut output = String::from("digraph workflow {\n  rankdir=LR;\n");
    for (id, task) in &plan.tasks {
        let status = if task.enabled { "solid" } else { "dashed" };
        output.push_str(&format!(
            "  \"{}\" [label=\"{}\",style={}];\n",
            escape(id),
            escape(id),
            status
        ));
        for dependency in &task.dependencies {
            output.push_str(&format!(
                "  \"{}\" -> \"{}\";\n",
                escape(dependency),
                escape(id)
            ));
        }
    }
    output.push_str("}\n");
    output
}

fn mermaid(plan: &WorkflowPlan) -> String {
    let mut output = String::from("flowchart LR\n");
    for (index, (id, task)) in plan.tasks.iter().enumerate() {
        output.push_str(&format!("  n{index}[\"{}\"]\n", escape(id)));
        for dependency in &task.dependencies {
            let source = plan
                .tasks
                .keys()
                .position(|candidate| candidate == dependency)
                .expect("known dependency");
            output.push_str(&format!("  n{source} --> n{index}\n"));
        }
    }
    output
}

fn escape(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

fn take_path(arguments: &mut Vec<String>, flag: &str) -> Result<Option<PathBuf>> {
    take_value(arguments, flag).map(|value| value.map(PathBuf::from))
}

fn take_value(arguments: &mut Vec<String>, flag: &str) -> Result<Option<String>> {
    let Some(index) = arguments.iter().position(|argument| argument == flag) else {
        return Ok(None);
    };
    ensure!(index + 1 < arguments.len(), "{flag} requires a value");
    let value = arguments.remove(index + 1);
    arguments.remove(index);
    Ok(Some(value))
}

fn print_json(value: &impl serde::Serialize) -> Result<()> {
    let mut stdout = std::io::stdout().lock();
    serde_json::to_writer_pretty(&mut stdout, value)?;
    stdout.write_all(b"\n")?;
    Ok(())
}
