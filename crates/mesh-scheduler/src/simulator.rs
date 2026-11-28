use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::{
    Algorithm, DataLocality, DependencyMap, ExecutionHistory, Locality, PendingTask,
    ResourceVector, SchedulerInput, SchedulingPolicy, UserPolicy, Worker, WorkerStatistics,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SimulationConfig {
    pub seed: u64,
    pub scheduling_overhead_ms: u64,
    pub duration_jitter_percent: u32,
    pub max_attempts: u32,
}

impl Default for SimulationConfig {
    fn default() -> Self {
        Self {
            seed: 7,
            scheduling_overhead_ms: 1,
            duration_jitter_percent: 10,
            max_attempts: 3,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SimulatedWorker {
    pub worker: Worker,
    pub join_at_ms: u64,
    pub leave_at_ms: Option<u64>,
    pub recovery_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Workload {
    pub name: String,
    pub tasks: Vec<PendingTask>,
    pub dependencies: DependencyMap,
    pub workers: Vec<SimulatedWorker>,
    pub locality: DataLocality,
    pub history: ExecutionHistory,
}

impl Workload {
    /// A reproducible bursty mix with CPU, memory, accelerator, locality, and
    /// heterogeneous worker performance.
    pub fn standard(seed: u64, task_count: u64) -> Self {
        let mut random = Random(seed);
        let mut cpu_wide = simulated_worker("cpu-wide", 16, 32 << 30, 0, 1100, 985_000, 2_000);
        cpu_wide.leave_at_ms = Some(15_000);
        let workers = vec![
            simulated_worker("cpu-fast", 8, 16 << 30, 0, 1600, 995_000, 0),
            cpu_wide,
            simulated_worker("gpu", 8, 24 << 30, 1, 1300, 970_000, 5_000),
        ];
        let mut tasks = Vec::new();
        let mut locality = BTreeMap::new();
        for id in 1..=task_count {
            let gpu = id % 7 == 0;
            let memory = (1 + random.below(4)) << 30;
            let submitted_at_ms = (id / 10) * 1_000 + random.below(100);
            let input_bytes = (1 + random.below(16)) << 20;
            tasks.push(PendingTask {
                id,
                class: if gpu { "gpu" } else { "cpu" }.into(),
                submitted_at_ms,
                priority: if id % 13 == 0 { 10 } else { 0 },
                estimated_duration_ms: 250 + random.below(2_000),
                resources: ResourceVector {
                    cpu: if gpu { 2 } else { 1 + random.below(4) as u32 },
                    memory_bytes: memory,
                    gpus: u32::from(gpu),
                    gpu_memory_bytes: if gpu { 2 << 30 } else { 0 },
                },
                os: Some("linux".into()),
                architectures: BTreeSet::new(),
                backend: if gpu { "cuda" } else { "native" }.into(),
                required_labels: BTreeSet::new(),
                input_bytes,
                input_artifacts: 1,
            });
            let worker = if id % 3 == 0 { "cpu-wide" } else { "cpu-fast" };
            locality.insert(
                (id, worker.into()),
                Locality {
                    cached_bytes: input_bytes,
                    cached_artifacts: 1,
                },
            );
        }
        Self {
            name: format!("standard-{seed}-{task_count}"),
            tasks,
            dependencies: BTreeMap::new(),
            workers,
            locality,
            history: BTreeMap::new(),
        }
    }
}

fn simulated_worker(
    id: &str,
    cpu: u32,
    memory: u64,
    gpus: u32,
    performance: u32,
    reliability: u32,
    join_at_ms: u64,
) -> SimulatedWorker {
    let capacity = ResourceVector {
        cpu,
        memory_bytes: memory,
        gpus,
        gpu_memory_bytes: if gpus > 0 { 12 << 30 } else { 0 },
    };
    SimulatedWorker {
        worker: Worker {
            id: id.into(),
            os: "linux".into(),
            architecture: "x86_64".into(),
            backends: BTreeSet::from([
                "native".into(),
                if gpus > 0 {
                    "cuda".into()
                } else {
                    "cpu".into()
                },
            ]),
            labels: BTreeSet::new(),
            capacity,
            available: capacity,
            performance_milli: performance,
            reliability_ppm: reliability,
            network_bytes_per_second: 100 << 20,
            network_latency_ms: 2,
            active_transfer_bytes: 0,
            weight: cpu,
            running: Vec::new(),
        },
        join_at_ms,
        leave_at_ms: None,
        recovery_ms: 500,
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct SimulationMetrics {
    pub makespan_ms: u64,
    pub completed: u64,
    pub failed_attempts: u64,
    pub throughput_per_hour: u64,
    pub utilization_ppm: u64,
    pub fairness_ppm: u64,
    pub starvation_count: u64,
    pub mean_wait_ms: u64,
    pub scheduling_overhead_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SimulationReport {
    pub workload: String,
    pub policy: String,
    pub seed: u64,
    pub metrics: SimulationMetrics,
}

#[derive(Clone)]
struct Active {
    task: PendingTask,
    worker_id: String,
    finish_ms: u64,
    failed: bool,
}

pub fn simulate(
    workload: &Workload,
    algorithm: Algorithm,
    config: &SimulationConfig,
) -> SimulationReport {
    let mut random = Random(config.seed);
    let mut now = 0;
    let mut pending = workload.tasks.clone();
    pending.sort_by_key(|task| (task.submitted_at_ms, task.id));
    let mut ready = Vec::new();
    let mut active: Vec<Active> = Vec::new();
    let mut completed = BTreeSet::new();
    let mut attempts = BTreeMap::<u64, u32>::new();
    let mut worker_stats = BTreeMap::<String, WorkerStatistics>::new();
    let mut recover_until = BTreeMap::<String, u64>::new();
    let mut busy_cpu_ms = 0u128;
    let mut capacity_cpu_ms = 0u128;
    let mut last_capacity_sample = 0;
    let mut waits = Vec::new();
    let mut scheduling_overhead = 0;

    while !pending.is_empty() || !ready.is_empty() || !active.is_empty() {
        let next_arrival = pending.first().map(|task| task.submitted_at_ms);
        let next_finish = active.iter().map(|task| task.finish_ms).min();
        let next_topology = workload
            .workers
            .iter()
            .flat_map(|worker| [Some(worker.join_at_ms), worker.leave_at_ms])
            .flatten()
            .chain(recover_until.values().copied())
            .filter(|time| *time > now)
            .min();
        if ready.is_empty() || active.iter().all(|task| task.finish_ms > now) {
            if let Some(next) = [next_arrival, next_finish, next_topology]
                .into_iter()
                .flatten()
                .filter(|time| *time > now)
                .min()
            {
                sample_capacity(
                    workload,
                    last_capacity_sample,
                    next,
                    &recover_until,
                    &mut capacity_cpu_ms,
                );
                last_capacity_sample = next;
                now = next;
            }
        }

        let mut finished = Vec::new();
        active.retain(|run| {
            let worker_left = workload
                .workers
                .iter()
                .find(|worker| worker.worker.id == run.worker_id)
                .and_then(|worker| worker.leave_at_ms)
                .is_some_and(|leave| leave <= now);
            if run.finish_ms <= now || worker_left {
                let mut ended = run.clone();
                ended.failed |= worker_left;
                finished.push(ended);
                false
            } else {
                true
            }
        });
        for run in finished {
            let stats = worker_stats.entry(run.worker_id.clone()).or_default();
            if run.failed {
                stats.failed += 1;
                let count = attempts.entry(run.task.id).or_default();
                if *count < config.max_attempts {
                    let mut task = run.task;
                    task.submitted_at_ms = now;
                    ready.push(task);
                }
                if let Some(worker) = workload
                    .workers
                    .iter()
                    .find(|worker| worker.worker.id == run.worker_id)
                {
                    recover_until.insert(run.worker_id, now.saturating_add(worker.recovery_ms));
                }
            } else {
                stats.completed += 1;
                completed.insert(run.task.id);
            }
        }
        let arrived = pending.partition_point(|task| task.submitted_at_ms <= now);
        ready.extend(pending.drain(..arrived));

        let mut workers: Vec<_> = workload
            .workers
            .iter()
            .filter(|sim| {
                sim.join_at_ms <= now
                    && sim.leave_at_ms.is_none_or(|leave| now < leave)
                    && recover_until
                        .get(&sim.worker.id)
                        .is_none_or(|until| now >= *until)
            })
            .map(|sim| sim.worker.clone())
            .collect();
        for worker in &mut workers {
            for run in active.iter().filter(|run| run.worker_id == worker.id) {
                worker.available.cpu = worker.available.cpu.saturating_sub(run.task.resources.cpu);
                worker.available.memory_bytes = worker
                    .available
                    .memory_bytes
                    .saturating_sub(run.task.resources.memory_bytes);
                worker.available.gpus = worker
                    .available
                    .gpus
                    .saturating_sub(run.task.resources.gpus);
                worker.available.gpu_memory_bytes = worker
                    .available
                    .gpu_memory_bytes
                    .saturating_sub(run.task.resources.gpu_memory_bytes);
                worker.running.push(crate::RunningTask {
                    task_id: run.task.id,
                    resources: run.task.resources,
                    predicted_finish_ms: run.finish_ms,
                });
            }
        }
        let policy = UserPolicy {
            algorithm,
            round_robin_cursor: completed.len() as u64,
            ..UserPolicy::default()
        };
        let decisions = algorithm.schedule(&SchedulerInput {
            now_ms: now,
            pending: &ready,
            dependencies: &workload.dependencies,
            completed: &completed,
            workers: &workers,
            history: &workload.history,
            locality: &workload.locality,
            worker_statistics: &worker_stats,
            policy: &policy,
        });
        if !decisions.is_empty() {
            scheduling_overhead += config.scheduling_overhead_ms;
            now = now.saturating_add(config.scheduling_overhead_ms);
        }
        let made_decision = !decisions.is_empty();
        for decision in decisions {
            let Some(position) = ready.iter().position(|task| task.id == decision.task_id) else {
                continue;
            };
            let task = ready.remove(position);
            let attempt = attempts.entry(task.id).or_default();
            *attempt += 1;
            let nominal = decision
                .predicted_finish_ms
                .saturating_sub(decision.predicted_start_ms)
                .max(1);
            let spread = nominal.saturating_mul(u64::from(config.duration_jitter_percent)) / 100;
            let jitter = if spread == 0 {
                0
            } else {
                random.below(spread.saturating_mul(2).saturating_add(1)) as i64 - spread as i64
            };
            let duration = nominal.saturating_add_signed(jitter).max(1);
            let reliability = workers
                .iter()
                .find(|worker| worker.id == decision.worker_id)
                .map_or(0, |worker| worker.reliability_ppm);
            let failed = random.below(1_000_000) >= u64::from(reliability);
            busy_cpu_ms += u128::from(task.resources.cpu) * u128::from(duration);
            waits.push(now.saturating_sub(task.submitted_at_ms));
            active.push(Active {
                task,
                worker_id: decision.worker_id,
                finish_ms: now.saturating_add(duration),
                failed,
            });
        }

        if !made_decision && decisions_empty_and_stuck(&pending, &ready, &active, now) {
            let future_worker = workload
                .workers
                .iter()
                .map(|worker| worker.join_at_ms)
                .filter(|join| *join > now)
                .min();
            if let Some(join) = future_worker {
                now = join;
            } else {
                break;
            }
        }
    }
    sample_capacity(
        workload,
        last_capacity_sample,
        now,
        &recover_until,
        &mut capacity_cpu_ms,
    );
    let completed_count = completed.len() as u64;
    let utilization = busy_cpu_ms
        .saturating_mul(1_000_000)
        .checked_div(capacity_cpu_ms)
        .unwrap_or(0)
        .min(1_000_000) as u64;
    let counts: Vec<u64> = workload
        .workers
        .iter()
        .map(|worker| {
            worker_stats
                .get(&worker.worker.id)
                .map_or(0, |stats| stats.completed)
        })
        .collect();
    let fairness = jain_ppm(&counts);
    let starvation_threshold = waits
        .iter()
        .copied()
        .sum::<u64>()
        .checked_div(waits.len().max(1) as u64)
        .unwrap_or(0)
        .saturating_mul(4)
        .max(1);
    let metrics = SimulationMetrics {
        makespan_ms: now,
        completed: completed_count,
        failed_attempts: worker_stats.values().map(|stats| stats.failed).sum(),
        throughput_per_hour: completed_count
            .saturating_mul(3_600_000)
            .checked_div(now.max(1))
            .unwrap_or(0),
        utilization_ppm: utilization,
        fairness_ppm: fairness,
        starvation_count: waits
            .iter()
            .filter(|wait| **wait > starvation_threshold)
            .count() as u64,
        mean_wait_ms: waits
            .iter()
            .sum::<u64>()
            .checked_div(waits.len().max(1) as u64)
            .unwrap_or(0),
        scheduling_overhead_ms: scheduling_overhead,
    };
    SimulationReport {
        workload: workload.name.clone(),
        policy: algorithm.name().into(),
        seed: config.seed,
        metrics,
    }
}

fn decisions_empty_and_stuck(
    pending: &[PendingTask],
    ready: &[PendingTask],
    active: &[Active],
    now: u64,
) -> bool {
    !ready.is_empty()
        && active.is_empty()
        && pending
            .first()
            .is_none_or(|task| task.submitted_at_ms > now)
}

fn sample_capacity(
    workload: &Workload,
    from: u64,
    to: u64,
    recovery: &BTreeMap<String, u64>,
    total: &mut u128,
) {
    if to <= from {
        return;
    }
    for worker in &workload.workers {
        let start = from
            .max(worker.join_at_ms)
            .max(recovery.get(&worker.worker.id).copied().unwrap_or(0));
        let end = to.min(worker.leave_at_ms.unwrap_or(to));
        if end > start {
            *total += u128::from(end - start) * u128::from(worker.worker.capacity.cpu);
        }
    }
}

fn jain_ppm(values: &[u64]) -> u64 {
    if values.is_empty() {
        return 0;
    }
    let sum: u128 = values.iter().map(|value| u128::from(*value)).sum();
    let squares: u128 = values.iter().map(|value| u128::from(*value).pow(2)).sum();
    if squares == 0 {
        0
    } else {
        (sum.pow(2) * 1_000_000 / (values.len() as u128 * squares)) as u64
    }
}

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0
    }

    fn below(&mut self, upper: u64) -> u64 {
        if upper == 0 { 0 } else { self.next() % upper }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn simulation_is_reproducible_and_exercises_dynamic_workers() {
        let workload = Workload::standard(11, 40);
        let config = SimulationConfig {
            seed: 9,
            ..SimulationConfig::default()
        };
        let first = simulate(&workload, Algorithm::EarliestCompletion, &config);
        assert_eq!(
            first,
            simulate(&workload, Algorithm::EarliestCompletion, &config)
        );
        assert_eq!(first.metrics.completed, 40);
        assert!(first.metrics.makespan_ms > 0);
        assert!(first.metrics.utilization_ppm <= 1_000_000);
    }
}
