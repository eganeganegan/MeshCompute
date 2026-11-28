use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

pub type DependencyMap = BTreeMap<u64, Vec<u64>>;
pub type ExecutionHistory = BTreeMap<(String, String), Statistics>;
pub type DataLocality = BTreeMap<(u64, String), Locality>;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct Locality {
    pub cached_bytes: u64,
    pub cached_artifacts: u32,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ResourceVector {
    pub cpu: u32,
    pub memory_bytes: u64,
    pub gpus: u32,
    pub gpu_memory_bytes: u64,
}

impl ResourceVector {
    pub fn fits(self, available: Self) -> bool {
        self.cpu <= available.cpu
            && self.memory_bytes <= available.memory_bytes
            && self.gpus <= available.gpus
            && self.gpu_memory_bytes <= available.gpu_memory_bytes
    }

    fn subtract(&mut self, other: Self) {
        self.cpu -= other.cpu;
        self.memory_bytes -= other.memory_bytes;
        self.gpus -= other.gpus;
        self.gpu_memory_bytes -= other.gpu_memory_bytes;
    }

    fn add(&mut self, other: Self) {
        self.cpu = self.cpu.saturating_add(other.cpu);
        self.memory_bytes = self.memory_bytes.saturating_add(other.memory_bytes);
        self.gpus = self.gpus.saturating_add(other.gpus);
        self.gpu_memory_bytes = self.gpu_memory_bytes.saturating_add(other.gpu_memory_bytes);
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PendingTask {
    pub id: u64,
    pub class: String,
    pub submitted_at_ms: u64,
    pub priority: i32,
    pub estimated_duration_ms: u64,
    pub resources: ResourceVector,
    pub os: Option<String>,
    pub architectures: BTreeSet<String>,
    pub backend: String,
    pub required_labels: BTreeSet<String>,
    pub input_bytes: u64,
    pub input_artifacts: u32,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct RunningTask {
    pub task_id: u64,
    pub resources: ResourceVector,
    pub predicted_finish_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Worker {
    pub id: String,
    pub os: String,
    pub architecture: String,
    pub backends: BTreeSet<String>,
    pub labels: BTreeSet<String>,
    pub capacity: ResourceVector,
    pub available: ResourceVector,
    /// Relative performance, where 1000 is the workload baseline.
    pub performance_milli: u32,
    /// Successful attempts per million. Zero makes the worker ineligible.
    pub reliability_ppm: u32,
    pub network_bytes_per_second: u64,
    /// Measured controller round-trip latency used once per non-local artifact.
    pub network_latency_ms: u64,
    /// Bytes already queued or in flight ahead of a newly staged transfer.
    pub active_transfer_bytes: u64,
    pub weight: u32,
    pub running: Vec<RunningTask>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct Statistics {
    pub samples: u64,
    pub mean_duration_ms: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct WorkerStatistics {
    pub completed: u64,
    pub failed: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Algorithm {
    Fifo,
    RoundRobin,
    WeightedRoundRobin,
    LeastLoaded,
    BinPacking,
    EarliestCompletion,
    Priority,
    ConservativeBackfill,
    Aging,
}

impl Algorithm {
    pub const ALL: [Self; 9] = [
        Self::Fifo,
        Self::RoundRobin,
        Self::WeightedRoundRobin,
        Self::LeastLoaded,
        Self::BinPacking,
        Self::EarliestCompletion,
        Self::Priority,
        Self::ConservativeBackfill,
        Self::Aging,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::Fifo => "fifo",
            Self::RoundRobin => "round-robin",
            Self::WeightedRoundRobin => "weighted-round-robin",
            Self::LeastLoaded => "least-loaded",
            Self::BinPacking => "bin-packing",
            Self::EarliestCompletion => "earliest-completion",
            Self::Priority => "priority",
            Self::ConservativeBackfill => "conservative-backfill",
            Self::Aging => "aging",
        }
    }
}

impl std::str::FromStr for Algorithm {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|algorithm| algorithm.name() == value)
            .ok_or_else(|| format!("unknown scheduling policy {value:?}"))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct UserPolicy {
    pub algorithm: Algorithm,
    pub round_robin_cursor: u64,
    pub aging_interval_ms: u64,
    pub locality_weight: u32,
    pub reliability_weight: u32,
    pub worker_weights: BTreeMap<String, u32>,
}

impl Default for UserPolicy {
    fn default() -> Self {
        Self {
            algorithm: Algorithm::Fifo,
            round_robin_cursor: 0,
            aging_interval_ms: 60_000,
            locality_weight: 1,
            reliability_weight: 1,
            worker_weights: BTreeMap::new(),
        }
    }
}

pub struct SchedulerInput<'a> {
    pub now_ms: u64,
    pub pending: &'a [PendingTask],
    pub dependencies: &'a DependencyMap,
    pub completed: &'a BTreeSet<u64>,
    pub workers: &'a [Worker],
    pub history: &'a ExecutionHistory,
    pub locality: &'a DataLocality,
    pub worker_statistics: &'a BTreeMap<String, WorkerStatistics>,
    pub policy: &'a UserPolicy,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PlacementDecision {
    pub task_id: u64,
    pub worker_id: String,
    pub predicted_start_ms: u64,
    pub predicted_finish_ms: u64,
    pub explanation: String,
}

/// Policy interface consumed by controllers and the simulator.
pub trait SchedulingPolicy: Send + Sync {
    fn schedule(&self, input: &SchedulerInput<'_>) -> Vec<PlacementDecision>;
}

impl SchedulingPolicy for Algorithm {
    fn schedule(&self, input: &SchedulerInput<'_>) -> Vec<PlacementDecision> {
        let mut tasks: Vec<_> = input
            .pending
            .iter()
            .filter(|task| ready(task.id, input))
            .collect();
        order_tasks(&mut tasks, *self, input);
        let mut workers = input.workers.to_vec();
        workers.sort_by(|a, b| a.id.cmp(&b.id));
        let mut decisions = Vec::new();
        let mut rr = input.policy.round_robin_cursor;
        let mut assigned = BTreeMap::<String, u64>::new();
        let mut placed = BTreeSet::<u64>::new();

        for task in tasks {
            let eligible: Vec<_> = workers
                .iter()
                .enumerate()
                .filter(|(_, worker)| {
                    compatible(task, worker) && task.resources.fits(worker.available)
                })
                .map(|(index, worker)| {
                    (
                        index,
                        score_worker(task, worker, *self, input, rr, &assigned),
                    )
                })
                .collect();
            if eligible.is_empty() {
                continue;
            }
            let chosen = eligible.into_iter().min_by(|(ai, a), (bi, b)| {
                a.cmp(b).then_with(|| workers[*ai].id.cmp(&workers[*bi].id))
            });
            let Some((index, score)) = chosen else {
                continue;
            };
            if *self == Algorithm::ConservativeBackfill
                && !backfill_safe(task, &workers[index], input, &placed)
            {
                continue;
            }
            let worker = &mut workers[index];
            let duration = predicted_duration(task, worker, input.history);
            let transfer = transfer_ms(task, worker, input.locality);
            let finish = input
                .now_ms
                .saturating_add(duration)
                .saturating_add(transfer);
            worker.available.subtract(task.resources);
            worker.running.push(RunningTask {
                task_id: task.id,
                resources: task.resources,
                predicted_finish_ms: finish,
            });
            *assigned.entry(worker.id.clone()).or_default() += 1;
            placed.insert(task.id);
            decisions.push(PlacementDecision {
                task_id: task.id,
                worker_id: worker.id.clone(),
                predicted_start_ms: input.now_ms,
                predicted_finish_ms: finish,
                explanation: explanation(*self, task, worker, duration, transfer, score),
            });
            rr = rr.saturating_add(1);
        }
        decisions.sort_by_key(|decision| decision.task_id);
        decisions
    }
}

fn ready(id: u64, input: &SchedulerInput<'_>) -> bool {
    input
        .dependencies
        .get(&id)
        .is_none_or(|dependencies| dependencies.iter().all(|id| input.completed.contains(id)))
}

fn compatible(task: &PendingTask, worker: &Worker) -> bool {
    worker.reliability_ppm > 0
        && task.os.as_ref().is_none_or(|os| os == &worker.os)
        && (task.architectures.is_empty() || task.architectures.contains(&worker.architecture))
        && worker.backends.contains(&task.backend)
        && task.required_labels.is_subset(&worker.labels)
}

fn order_tasks(tasks: &mut Vec<&PendingTask>, algorithm: Algorithm, input: &SchedulerInput<'_>) {
    tasks.sort_by(|a, b| match algorithm {
        Algorithm::Priority => b.priority.cmp(&a.priority).then_with(|| fifo(a, b)),
        Algorithm::Aging => {
            let interval = input.policy.aging_interval_ms.max(1);
            let a_age = input.now_ms.saturating_sub(a.submitted_at_ms) / interval;
            let b_age = input.now_ms.saturating_sub(b.submitted_at_ms) / interval;
            (i64::from(b.priority) + b_age as i64)
                .cmp(&(i64::from(a.priority) + a_age as i64))
                .then_with(|| fifo(a, b))
        }
        _ => fifo(a, b),
    });
}

fn fifo(a: &PendingTask, b: &PendingTask) -> std::cmp::Ordering {
    a.submitted_at_ms
        .cmp(&b.submitted_at_ms)
        .then_with(|| a.id.cmp(&b.id))
}

/// A lexicographic integer score. Lower is better; IDs break all ties.
fn score_worker(
    task: &PendingTask,
    worker: &Worker,
    algorithm: Algorithm,
    input: &SchedulerInput<'_>,
    rr: u64,
    assigned: &BTreeMap<String, u64>,
) -> (u128, u128, u128) {
    let capacity = u128::from(worker.capacity.cpu.max(1));
    let used = u128::from(worker.capacity.cpu.saturating_sub(worker.available.cpu));
    let duration = u128::from(predicted_duration(task, worker, input.history));
    let transfer = u128::from(transfer_ms(task, worker, input.locality))
        * u128::from(input.policy.locality_weight);
    let reliability_penalty = u128::from(1_000_000u32.saturating_sub(worker.reliability_ppm))
        * u128::from(input.policy.reliability_weight);
    match algorithm {
        Algorithm::RoundRobin => {
            let count = input.workers.len().max(1) as u64;
            let position = input
                .workers
                .iter()
                .map(|w| &w.id)
                .collect::<BTreeSet<_>>()
                .iter()
                .position(|id| **id == worker.id)
                .unwrap_or(0) as u64;
            (u128::from((position + count - rr % count) % count), 0, 0)
        }
        Algorithm::WeightedRoundRobin => {
            let weight = input
                .policy
                .worker_weights
                .get(&worker.id)
                .copied()
                .unwrap_or(worker.weight)
                .max(1);
            let completed = input
                .worker_statistics
                .get(&worker.id)
                .map_or(0, |stats| stats.completed);
            (
                u128::from(
                    completed.saturating_add(assigned.get(&worker.id).copied().unwrap_or(0)),
                ) * 1_000_000
                    / u128::from(weight),
                used * 1_000_000 / capacity,
                0,
            )
        }
        Algorithm::LeastLoaded => (
            used * 1_000_000 / capacity,
            worker.running.len() as u128,
            duration,
        ),
        Algorithm::BinPacking => {
            let cpu_left = worker.available.cpu - task.resources.cpu;
            let memory_left = worker.available.memory_bytes - task.resources.memory_bytes;
            let gpu_left = worker.available.gpus - task.resources.gpus;
            let gpu_memory_left =
                worker.available.gpu_memory_bytes - task.resources.gpu_memory_bytes;
            let residual = normalized_residual(
                task.resources.cpu.into(),
                cpu_left.into(),
                worker.capacity.cpu.into(),
            ) + normalized_residual(
                task.resources.memory_bytes,
                memory_left,
                worker.capacity.memory_bytes,
            ) + normalized_residual(
                task.resources.gpus.into(),
                gpu_left.into(),
                worker.capacity.gpus.into(),
            ) + normalized_residual(
                task.resources.gpu_memory_bytes,
                gpu_memory_left,
                worker.capacity.gpu_memory_bytes,
            );
            (residual, u128::from(cpu_left), u128::from(memory_left))
        }
        Algorithm::EarliestCompletion => {
            (duration + transfer + reliability_penalty, transfer, used)
        }
        _ => (0, 0, 0),
    }
}

fn normalized_residual(requested: u64, remaining: u64, capacity: u64) -> u128 {
    if requested == 0 {
        0
    } else {
        u128::from(remaining) * 1_000_000 / u128::from(capacity.max(1))
    }
}

fn predicted_duration(task: &PendingTask, worker: &Worker, history: &ExecutionHistory) -> u64 {
    let compute = history
        .get(&(task.class.clone(), worker.id.clone()))
        .filter(|stats| stats.samples > 0)
        .map(|stats| stats.mean_duration_ms.max(1))
        .unwrap_or_else(|| {
            task.estimated_duration_ms
                .max(1)
                .saturating_mul(1000)
                .div_ceil(u64::from(worker.performance_milli.max(1)))
        });
    compute
        .saturating_mul(1_000_000)
        .div_ceil(u64::from(worker.reliability_ppm.max(1)))
}

fn transfer_ms(task: &PendingTask, worker: &Worker, locality: &DataLocality) -> u64 {
    let local = locality
        .get(&(task.id, worker.id.clone()))
        .copied()
        .unwrap_or_default();
    let missing_bytes = task
        .input_bytes
        .saturating_sub(local.cached_bytes.min(task.input_bytes));
    let missing_artifacts = task
        .input_artifacts
        .saturating_sub(local.cached_artifacts.min(task.input_artifacts));
    estimate_transfer_ms(
        missing_bytes,
        missing_artifacts,
        worker.network_bytes_per_second,
        worker.network_latency_ms,
        worker.active_transfer_bytes,
    )
}

pub fn estimate_transfer_ms(
    missing_bytes: u64,
    missing_artifacts: u32,
    bandwidth: u64,
    latency_ms: u64,
    active_bytes: u64,
) -> u64 {
    if missing_bytes == 0 && missing_artifacts == 0 {
        return 0;
    }
    missing_bytes
        .saturating_add(active_bytes)
        .saturating_mul(1000)
        .div_ceil(bandwidth.max(1))
        .saturating_add(latency_ms.saturating_mul(u64::from(missing_artifacts)))
}

fn backfill_safe(
    task: &PendingTask,
    worker: &Worker,
    input: &SchedulerInput<'_>,
    placed: &BTreeSet<u64>,
) -> bool {
    let finish = input
        .now_ms
        .saturating_add(predicted_duration(task, worker, input.history))
        .saturating_add(transfer_ms(task, worker, input.locality));
    input
        .pending
        .iter()
        .filter(|earlier| {
            !placed.contains(&earlier.id) && ready(earlier.id, input) && fifo(earlier, task).is_lt()
        })
        .filter(|earlier| compatible(earlier, worker))
        .all(|earlier| reservation_time(earlier, worker).is_none_or(|time| finish <= time))
}

fn reservation_time(task: &PendingTask, worker: &Worker) -> Option<u64> {
    if task.resources.fits(worker.available) {
        return Some(0);
    }
    let mut available = worker.available;
    let mut running = worker.running.clone();
    running.sort_by_key(|run| (run.predicted_finish_ms, run.task_id));
    running.into_iter().find_map(|run| {
        available.add(run.resources);
        task.resources
            .fits(available)
            .then_some(run.predicted_finish_ms)
    })
}

fn explanation(
    algorithm: Algorithm,
    task: &PendingTask,
    worker: &Worker,
    duration: u64,
    transfer: u64,
    score: (u128, u128, u128),
) -> String {
    format!(
        "{} selected worker {} for task {}: compatible os/arch/backend/labels, resources fit, predicted compute={}ms transfer={}ms reliability={}ppm score={:?}",
        algorithm.name(),
        worker.id,
        task.id,
        duration,
        transfer,
        worker.reliability_ppm,
        score
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn task(id: u64) -> PendingTask {
        PendingTask {
            id,
            class: "x".into(),
            submitted_at_ms: id,
            priority: 0,
            estimated_duration_ms: 100,
            resources: ResourceVector {
                cpu: 1,
                memory_bytes: 1,
                ..ResourceVector::default()
            },
            os: Some("linux".into()),
            architectures: BTreeSet::new(),
            backend: "native".into(),
            required_labels: BTreeSet::new(),
            input_bytes: 0,
            input_artifacts: 0,
        }
    }

    fn worker(id: &str, available: u32) -> Worker {
        Worker {
            id: id.into(),
            os: "linux".into(),
            architecture: "x86_64".into(),
            backends: BTreeSet::from(["native".into()]),
            labels: BTreeSet::new(),
            capacity: ResourceVector {
                cpu: 4,
                memory_bytes: 8,
                ..ResourceVector::default()
            },
            available: ResourceVector {
                cpu: available,
                memory_bytes: 8,
                ..ResourceVector::default()
            },
            performance_milli: 1000,
            reliability_ppm: 1_000_000,
            network_bytes_per_second: 1_000_000,
            network_latency_ms: 1,
            active_transfer_bytes: 0,
            weight: 1,
            running: Vec::new(),
        }
    }

    fn run(
        algorithm: Algorithm,
        tasks: &[PendingTask],
        workers: &[Worker],
        now: u64,
    ) -> Vec<PlacementDecision> {
        let policy = UserPolicy {
            algorithm,
            aging_interval_ms: 10,
            ..UserPolicy::default()
        };
        algorithm.schedule(&SchedulerInput {
            now_ms: now,
            pending: tasks,
            dependencies: &BTreeMap::new(),
            completed: &BTreeSet::new(),
            workers,
            history: &BTreeMap::new(),
            locality: &BTreeMap::new(),
            worker_statistics: &BTreeMap::new(),
            policy: &policy,
        })
    }

    #[test]
    fn policies_are_deterministic_for_equivalent_inputs() {
        let tasks = vec![task(2), task(1)];
        let workers = vec![worker("b", 4), worker("a", 4)];
        for algorithm in Algorithm::ALL {
            assert_eq!(
                run(algorithm, &tasks, &workers, 100),
                run(algorithm, &tasks, &workers, 100)
            );
        }
    }

    #[test]
    fn dependency_compatibility_and_load_are_respected() {
        let tasks = vec![task(1), task(2)];
        let mut dependencies = BTreeMap::new();
        dependencies.insert(1, vec![99]);
        let workers = vec![worker("busy", 1), worker("idle", 4)];
        let policy = UserPolicy {
            algorithm: Algorithm::LeastLoaded,
            ..UserPolicy::default()
        };
        let decisions = Algorithm::LeastLoaded.schedule(&SchedulerInput {
            now_ms: 3,
            pending: &tasks,
            dependencies: &dependencies,
            completed: &BTreeSet::new(),
            workers: &workers,
            history: &BTreeMap::new(),
            locality: &BTreeMap::new(),
            worker_statistics: &BTreeMap::new(),
            policy: &policy,
        });
        assert_eq!(decisions.len(), 1);
        assert_eq!(
            (decisions[0].task_id, decisions[0].worker_id.as_str()),
            (2, "idle")
        );
    }

    #[test]
    fn aging_eventually_promotes_old_low_priority_work() {
        let mut old = task(1);
        old.submitted_at_ms = 0;
        let mut new = task(2);
        new.submitted_at_ms = 99;
        new.priority = 5;
        let decisions = run(Algorithm::Aging, &[old, new], &[worker("one", 1)], 100);
        assert_eq!(decisions[0].task_id, 1);
    }

    #[test]
    fn rotation_weights_and_packing_choose_distinct_workers() {
        let tasks = vec![task(1), task(2), task(3)];
        let mut a = worker("a", 2);
        a.capacity.cpu = 2;
        a.weight = 2;
        let mut b = worker("b", 1);
        b.capacity.cpu = 8;
        b.weight = 1;

        let mut policy = UserPolicy {
            algorithm: Algorithm::RoundRobin,
            round_robin_cursor: 1,
            ..UserPolicy::default()
        };
        let round_robin = Algorithm::RoundRobin.schedule(&SchedulerInput {
            now_ms: 0,
            pending: &tasks,
            dependencies: &BTreeMap::new(),
            completed: &BTreeSet::new(),
            workers: &[a.clone(), b.clone()],
            history: &BTreeMap::new(),
            locality: &BTreeMap::new(),
            worker_statistics: &BTreeMap::new(),
            policy: &policy,
        });
        assert_eq!(round_robin[0].worker_id, "b");

        policy.algorithm = Algorithm::WeightedRoundRobin;
        let weighted = Algorithm::WeightedRoundRobin.schedule(&SchedulerInput {
            now_ms: 0,
            pending: &tasks,
            dependencies: &BTreeMap::new(),
            completed: &BTreeSet::new(),
            workers: &[a.clone(), b.clone()],
            history: &BTreeMap::new(),
            locality: &BTreeMap::new(),
            worker_statistics: &BTreeMap::new(),
            policy: &policy,
        });
        assert_eq!(
            weighted
                .iter()
                .filter(|decision| decision.worker_id == "a")
                .count(),
            2
        );

        b.available.cpu = 8;
        let packed = run(Algorithm::BinPacking, &[task(1)], &[a, b], 0);
        assert_eq!(packed[0].worker_id, "a");
    }

    #[test]
    fn prediction_priority_and_history_affect_placement() {
        let low = task(1);
        let mut high = task(2);
        high.priority = 9;
        let priority = run(Algorithm::Priority, &[low, high], &[worker("one", 1)], 10);
        assert_eq!(priority[0].task_id, 2);

        let mut slow = worker("slow", 1);
        slow.performance_milli = 500;
        let mut fast = worker("fast", 1);
        fast.performance_milli = 2_000;
        let predicted = run(
            Algorithm::EarliestCompletion,
            &[task(1)],
            &[slow.clone(), fast],
            0,
        );
        assert_eq!(predicted[0].worker_id, "fast");

        let mut history = BTreeMap::new();
        history.insert(
            ("x".into(), "slow".into()),
            Statistics {
                samples: 10,
                mean_duration_ms: 5,
            },
        );
        let policy = UserPolicy {
            algorithm: Algorithm::EarliestCompletion,
            ..UserPolicy::default()
        };
        let historical = Algorithm::EarliestCompletion.schedule(&SchedulerInput {
            now_ms: 0,
            pending: &[task(1)],
            dependencies: &BTreeMap::new(),
            completed: &BTreeSet::new(),
            workers: &[slow, worker("fast", 1)],
            history: &history,
            locality: &BTreeMap::new(),
            worker_statistics: &BTreeMap::new(),
            policy: &policy,
        });
        assert_eq!(historical[0].worker_id, "slow");
    }

    #[test]
    fn cached_inputs_can_outweigh_faster_compute() {
        let mut data_task = task(1);
        data_task.estimated_duration_ms = 1_000;
        data_task.input_bytes = 1_000_000_000;
        data_task.input_artifacts = 2;
        let mut cached = worker("cached-slow", 1);
        cached.performance_milli = 500;
        cached.network_bytes_per_second = 10_000_000;
        let mut remote = worker("remote-fast", 1);
        remote.performance_milli = 2_000;
        remote.network_bytes_per_second = 10_000_000;
        let locality = BTreeMap::from([(
            (data_task.id, cached.id.clone()),
            Locality {
                cached_bytes: data_task.input_bytes,
                cached_artifacts: data_task.input_artifacts,
            },
        )]);
        let policy = UserPolicy {
            algorithm: Algorithm::EarliestCompletion,
            ..UserPolicy::default()
        };
        let decisions = Algorithm::EarliestCompletion.schedule(&SchedulerInput {
            now_ms: 0,
            pending: &[data_task],
            dependencies: &BTreeMap::new(),
            completed: &BTreeSet::new(),
            workers: &[cached, remote],
            history: &BTreeMap::new(),
            locality: &locality,
            worker_statistics: &BTreeMap::new(),
            policy: &policy,
        });
        assert_eq!(decisions[0].worker_id, "cached-slow");
        assert!(decisions[0].explanation.contains("transfer=0ms"));
    }

    #[test]
    fn conservative_backfill_preserves_earlier_reservations() {
        let mut head = task(1);
        head.resources.cpu = 4;
        let mut short = task(2);
        short.estimated_duration_ms = 100;
        let mut long = task(3);
        long.estimated_duration_ms = 600;
        let mut worker = worker("one", 1);
        worker.running.push(RunningTask {
            task_id: 99,
            resources: ResourceVector {
                cpu: 3,
                ..ResourceVector::default()
            },
            predicted_finish_ms: 500,
        });
        assert_eq!(
            run(
                Algorithm::ConservativeBackfill,
                &[head.clone(), short],
                &[worker.clone()],
                0
            )[0]
            .task_id,
            2
        );
        assert!(run(Algorithm::ConservativeBackfill, &[head, long], &[worker], 0).is_empty());
    }
}
