use std::{
    collections::{BTreeMap, BTreeSet},
    time::Instant,
};

use serde::{Deserialize, Serialize};

use crate::{
    ExplorationConfig, HardwareFingerprint, ModelConfig, OnlinePerformanceModel, OnlineSelector,
    PERFORMANCE_RECORD_SCHEMA_VERSION, PerformanceCandidate, PerformanceRecord, PowerState,
    ResourceVector, RuntimePrediction, ThermalState,
};

pub const EVALUATION_DATASET_SCHEMA_VERSION: u32 = 1;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct EvaluationDataset {
    pub schema_version: u32,
    pub name: String,
    pub source: String,
    /// The first N chronological operations are training-only. Evaluation never
    /// reports metrics from them.
    pub training_operation_count: u64,
    /// Index within the evaluation partition where an environment change begins.
    pub change_after_evaluation_operation: Option<u64>,
    /// Records sharing an operation ID are eligible counterfactual alternatives.
    pub records: Vec<PerformanceRecord>,
}

impl EvaluationDataset {
    pub fn validate(&self) -> Result<(), String> {
        if self.schema_version != EVALUATION_DATASET_SCHEMA_VERSION {
            return Err(format!(
                "unsupported evaluation dataset schema {}; expected {}",
                self.schema_version, EVALUATION_DATASET_SCHEMA_VERSION
            ));
        }
        if self.name.is_empty() || self.source.is_empty() {
            return Err("dataset name and source are required".into());
        }
        for record in &self.records {
            record.validate()?;
        }
        let operations = self.operation_ids();
        if operations.len() < 2 {
            return Err("evaluation dataset needs at least two operations".into());
        }
        if self.training_operation_count == 0
            || self.training_operation_count as usize >= operations.len()
        {
            return Err(
                "training_operation_count must leave non-empty training and evaluation partitions"
                    .into(),
            );
        }
        Ok(())
    }

    pub fn operation_ids(&self) -> Vec<String> {
        let mut first_seen = BTreeMap::<String, u64>::new();
        for record in &self.records {
            first_seen
                .entry(record.operation_id.clone())
                .and_modify(|timestamp| *timestamp = (*timestamp).min(record.observed_at_ms))
                .or_insert(record.observed_at_ms);
        }
        let mut operations: Vec<_> = first_seen.into_iter().collect();
        operations.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
        operations.into_iter().map(|(id, _)| id).collect()
    }

    /// Complete counterfactual data for three heterogeneous workers. Evaluation
    /// operations include a sustained slowdown on the initially fastest worker.
    pub fn synthetic(seed: u64, operation_count: u64) -> Self {
        let operation_count = operation_count.max(20);
        let training_count = (operation_count / 3).max(6);
        let evaluation_count = operation_count - training_count;
        let change = evaluation_count / 2;
        let mut random = Random(seed);
        let workers = [
            ("cpu-fast", "native", 1_700u32, 8u32, None),
            ("cpu-wide", "native", 1_150, 16, None),
            ("gpu", "cuda", 2_300, 8, Some("synthetic-gpu")),
            ("edge-new", "native", 1_400, 4, None),
        ];
        let mut records = Vec::new();
        for operation in 0..operation_count {
            let family = if operation % 5 == 0 {
                "matmul"
            } else {
                "vector"
            };
            let size = 128 + random.below(1_920);
            let input_bytes = size.saturating_mul(if family == "matmul" { size } else { 16 });
            let baseline = if family == "matmul" {
                size.saturating_mul(size).div_ceil(2_000).max(10)
            } else {
                size.div_ceil(4).max(10)
            };
            for (worker, backend, calibration, cores, accelerator) in workers {
                if worker == "edge-new" && operation < training_count {
                    continue;
                }
                if family == "vector" && backend == "cuda" && operation % 2 == 1 {
                    continue;
                }
                let mut execution = baseline
                    .saturating_mul(1000)
                    .div_ceil(u64::from(calibration));
                if worker == "gpu" {
                    execution = execution.saturating_add(20);
                }
                if worker == "cpu-fast" && operation >= training_count.saturating_add(change) {
                    execution = execution.saturating_mul(2);
                }
                execution = execution
                    .saturating_add(random.below(execution.div_ceil(5).max(1)))
                    .max(1);
                let staging_rate = if worker == "gpu" {
                    200 << 20
                } else {
                    100 << 20
                };
                let staging = input_bytes.saturating_mul(1000).div_ceil(staging_rate);
                records.push(PerformanceRecord {
                    schema_version: PERFORMANCE_RECORD_SCHEMA_VERSION,
                    operation_id: format!("synthetic-{operation:06}"),
                    observed_at_ms: operation.saturating_mul(250),
                    task_family: family.into(),
                    input_dimensions: if family == "matmul" {
                        vec![size, size, size]
                    } else {
                        vec![size]
                    },
                    input_artifact_sizes: vec![input_bytes],
                    input_bytes_transferred: input_bytes,
                    output_bytes: size.saturating_mul(8),
                    calibration_baseline_ms: baseline,
                    worker_id: worker.into(),
                    hardware: HardwareFingerprint {
                        id: worker.into(),
                        architecture: "x86_64".into(),
                        cpu_cores: cores,
                        memory_bytes: 32 << 30,
                        accelerator: accelerator.map(str::to_owned),
                        calibration_milli: calibration,
                    },
                    backend: backend.into(),
                    allocated_resources: ResourceVector {
                        cpu: if backend == "cuda" { 2 } else { 1 },
                        memory_bytes: input_bytes.saturating_mul(2),
                        gpus: u32::from(backend == "cuda"),
                        gpu_memory_bytes: if backend == "cuda" { 4 << 30 } else { 0 },
                    },
                    queue_delay_ms: 0,
                    data_staging_ms: staging,
                    execution_ms: execution,
                    output_transfer_ms: 1,
                    peak_memory_bytes: Some(input_bytes.saturating_mul(2)),
                    thermal_state: Some(
                        if worker == "cpu-fast"
                            && operation >= training_count.saturating_add(change)
                        {
                            ThermalState::Throttled
                        } else {
                            ThermalState::Nominal
                        },
                    ),
                    power_state: Some(PowerState::Ac),
                    utilization_milli: Some(100),
                    succeeded: true,
                });
            }
        }
        Self {
            schema_version: EVALUATION_DATASET_SCHEMA_VERSION,
            name: format!("synthetic-heterogeneous-{seed}-{operation_count}"),
            source: "deterministic synthetic complete-counterfactual generator".into(),
            training_operation_count: training_count,
            change_after_evaluation_operation: Some(change),
            records,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum EvaluationPolicy {
    Fifo,
    WeightedRoundRobin,
    LeastLoaded,
    Predictive,
    Oracle,
}

impl EvaluationPolicy {
    pub const ALL: [Self; 5] = [
        Self::Fifo,
        Self::WeightedRoundRobin,
        Self::LeastLoaded,
        Self::Predictive,
        Self::Oracle,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::Fifo => "fifo",
            Self::WeightedRoundRobin => "weighted-round-robin",
            Self::LeastLoaded => "least-loaded",
            Self::Predictive => "predictive",
            Self::Oracle => "oracle",
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct EvaluationMetrics {
    pub evaluated_operations: u64,
    pub mean_absolute_error_ms: u64,
    pub mean_absolute_percentage_error_ppm: u64,
    pub cold_start_mean_absolute_error_ms: u64,
    pub post_change_mean_absolute_error_ms: u64,
    pub makespan_ms: u64,
    pub utilization_ppm: u64,
    pub worker_utilization_ppm: BTreeMap<String, u64>,
    pub explored_operations: u64,
    pub mean_scheduling_overhead_ns: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct EvaluationReport {
    pub dataset: String,
    pub dataset_schema_version: u32,
    pub performance_record_schema_version: u32,
    pub training_operations: u64,
    pub evaluation_operations: u64,
    pub policy: String,
    pub metrics: EvaluationMetrics,
}

#[derive(Clone)]
struct PendingObservation {
    complete_at_ms: u64,
    record: PerformanceRecord,
}

pub fn evaluate_dataset(dataset: &EvaluationDataset) -> Result<Vec<EvaluationReport>, String> {
    dataset.validate()?;
    EvaluationPolicy::ALL
        .into_iter()
        .map(|policy| evaluate_policy(dataset, policy))
        .collect()
}

fn evaluate_policy(
    dataset: &EvaluationDataset,
    policy: EvaluationPolicy,
) -> Result<EvaluationReport, String> {
    let operation_ids = dataset.operation_ids();
    let split = dataset.training_operation_count as usize;
    let training: BTreeSet<_> = operation_ids[..split].iter().cloned().collect();
    let evaluation = &operation_ids[split..];
    let by_operation = records_by_operation(&dataset.records);
    let mut model = OnlinePerformanceModel::new(ModelConfig::default());
    for record in dataset
        .records
        .iter()
        .filter(|record| training.contains(&record.operation_id))
    {
        model.observe(record)?;
    }
    let mut selector = OnlineSelector::new(model, ExplorationConfig::default());
    let mut available_at = BTreeMap::<String, u64>::new();
    let mut busy_ms = BTreeMap::<String, u64>::new();
    let mut weighted_counts = BTreeMap::<String, u64>::new();
    let mut pending_observations = Vec::<PendingObservation>::new();
    let mut absolute_errors = Vec::new();
    let mut percentage_errors = Vec::new();
    let mut cold_errors = Vec::new();
    let mut post_change_errors = Vec::new();
    let mut explored = 0u64;
    let mut overhead_ns = 0u128;
    let mut first_arrival = None;
    let mut last_finish = 0u64;

    for (evaluation_index, operation_id) in evaluation.iter().enumerate() {
        let alternatives = by_operation
            .get(operation_id)
            .ok_or_else(|| format!("operation {operation_id:?} has no records"))?;
        let arrival = alternatives
            .iter()
            .map(|record| record.observed_at_ms)
            .min()
            .unwrap_or(0);
        first_arrival.get_or_insert(arrival);
        pending_observations.sort_by_key(|observation| observation.complete_at_ms);
        let completed =
            pending_observations.partition_point(|entry| entry.complete_at_ms <= arrival);
        for observation in pending_observations.drain(..completed) {
            selector.observe(&observation.record)?;
        }
        let candidates: Vec<_> = alternatives
            .iter()
            .map(|record| {
                let mut query = record.as_query();
                query.queued_work_ms = available_at
                    .get(&record.worker_id)
                    .copied()
                    .unwrap_or(arrival)
                    .saturating_sub(arrival);
                PerformanceCandidate {
                    worker_id: record.worker_id.clone(),
                    backend: record.backend.clone(),
                    query,
                }
            })
            .collect();
        let started = Instant::now();
        let (selected_index, prediction, was_explored) = choose(
            policy,
            alternatives,
            &candidates,
            &available_at,
            arrival,
            &mut weighted_counts,
            &mut selector,
        )?;
        overhead_ns = overhead_ns.saturating_add(started.elapsed().as_nanos());
        explored += u64::from(was_explored);
        let actual = alternatives[selected_index];
        let start = available_at
            .get(&actual.worker_id)
            .copied()
            .unwrap_or(arrival)
            .max(arrival);
        let service = actual
            .data_staging_ms
            .saturating_add(actual.execution_ms)
            .saturating_add(actual.output_transfer_ms);
        let finish = start.saturating_add(service);
        available_at.insert(actual.worker_id.clone(), finish);
        *busy_ms.entry(actual.worker_id.clone()).or_default() += service;
        last_finish = last_finish.max(finish);
        let actual_total = finish.saturating_sub(arrival);
        let error = prediction.expected_completion_ms.abs_diff(actual_total);
        absolute_errors.push(error);
        percentage_errors.push(error.saturating_mul(1_000_000) / actual_total.max(1));
        if prediction.unfamiliar {
            cold_errors.push(error);
        }
        if dataset
            .change_after_evaluation_operation
            .is_some_and(|change| evaluation_index as u64 >= change)
        {
            post_change_errors.push(error);
        }
        let mut observation = actual.clone();
        observation.queue_delay_ms = start.saturating_sub(arrival);
        observation.observed_at_ms = finish;
        pending_observations.push(PendingObservation {
            complete_at_ms: finish,
            record: observation,
        });
    }

    let makespan = last_finish.saturating_sub(first_arrival.unwrap_or(0));
    let workers: BTreeSet<_> = dataset
        .records
        .iter()
        .map(|record| record.worker_id.clone())
        .collect();
    let worker_utilization = workers
        .iter()
        .map(|worker| {
            (
                worker.clone(),
                busy_ms
                    .get(worker)
                    .copied()
                    .unwrap_or(0)
                    .saturating_mul(1_000_000)
                    / makespan.max(1),
            )
        })
        .collect::<BTreeMap<_, _>>();
    let utilization = busy_ms
        .values()
        .copied()
        .sum::<u64>()
        .saturating_mul(1_000_000)
        / makespan.max(1).saturating_mul(workers.len().max(1) as u64);
    let count = evaluation.len() as u64;
    Ok(EvaluationReport {
        dataset: dataset.name.clone(),
        dataset_schema_version: dataset.schema_version,
        performance_record_schema_version: PERFORMANCE_RECORD_SCHEMA_VERSION,
        training_operations: dataset.training_operation_count,
        evaluation_operations: count,
        policy: policy.name().into(),
        metrics: EvaluationMetrics {
            evaluated_operations: count,
            mean_absolute_error_ms: mean(&absolute_errors),
            mean_absolute_percentage_error_ppm: mean(&percentage_errors),
            cold_start_mean_absolute_error_ms: mean(&cold_errors),
            post_change_mean_absolute_error_ms: mean(&post_change_errors),
            makespan_ms: makespan,
            utilization_ppm: utilization,
            worker_utilization_ppm: worker_utilization,
            explored_operations: explored,
            mean_scheduling_overhead_ns: overhead_ns
                .checked_div(u128::from(count.max(1)))
                .unwrap_or(0)
                .min(u128::from(u64::MAX)) as u64,
        },
    })
}

fn choose(
    policy: EvaluationPolicy,
    alternatives: &[&PerformanceRecord],
    candidates: &[PerformanceCandidate],
    available_at: &BTreeMap<String, u64>,
    arrival: u64,
    weighted_counts: &mut BTreeMap<String, u64>,
    selector: &mut OnlineSelector,
) -> Result<(usize, RuntimePrediction, bool), String> {
    let index = match policy {
        EvaluationPolicy::Fifo => alternatives
            .iter()
            .enumerate()
            .min_by_key(|(_, record)| (&record.worker_id, &record.backend))
            .map(|(index, _)| index),
        EvaluationPolicy::LeastLoaded => alternatives
            .iter()
            .enumerate()
            .min_by_key(|(_, record)| {
                (
                    available_at
                        .get(&record.worker_id)
                        .copied()
                        .unwrap_or(arrival)
                        .saturating_sub(arrival),
                    &record.worker_id,
                    &record.backend,
                )
            })
            .map(|(index, _)| index),
        EvaluationPolicy::WeightedRoundRobin => alternatives
            .iter()
            .enumerate()
            .min_by_key(|(_, record)| {
                let count = weighted_counts.get(&record.worker_id).copied().unwrap_or(0);
                (
                    count.saturating_mul(1_000_000) / u64::from(record.hardware.cpu_cores.max(1)),
                    &record.worker_id,
                    &record.backend,
                )
            })
            .map(|(index, _)| index),
        EvaluationPolicy::Oracle => alternatives
            .iter()
            .enumerate()
            .min_by_key(|(_, record)| {
                let queue = available_at
                    .get(&record.worker_id)
                    .copied()
                    .unwrap_or(arrival)
                    .saturating_sub(arrival);
                (
                    queue
                        .saturating_add(record.data_staging_ms)
                        .saturating_add(record.execution_ms)
                        .saturating_add(record.output_transfer_ms),
                    &record.worker_id,
                    &record.backend,
                )
            })
            .map(|(index, _)| index),
        EvaluationPolicy::Predictive => {
            let selection = selector
                .select(candidates)
                .ok_or_else(|| "operation has no prediction candidates".to_owned())?;
            let index = alternatives
                .iter()
                .position(|record| {
                    record.worker_id == selection.worker_id && record.backend == selection.backend
                })
                .ok_or_else(|| "selected candidate disappeared".to_owned())?;
            return Ok((index, selection.prediction, selection.explored));
        }
    }
    .ok_or_else(|| "operation has no alternatives".to_owned())?;
    let record = alternatives[index];
    *weighted_counts.entry(record.worker_id.clone()).or_default() += 1;
    Ok((
        index,
        selector.model().predict(&candidates[index].query),
        false,
    ))
}

fn records_by_operation(
    records: &[PerformanceRecord],
) -> BTreeMap<String, Vec<&PerformanceRecord>> {
    let mut grouped = BTreeMap::<String, Vec<&PerformanceRecord>>::new();
    for record in records {
        grouped
            .entry(record.operation_id.clone())
            .or_default()
            .push(record);
    }
    for alternatives in grouped.values_mut() {
        alternatives.sort_by(|a, b| {
            a.worker_id
                .cmp(&b.worker_id)
                .then_with(|| a.backend.cmp(&b.backend))
        });
    }
    grouped
}

fn mean(values: &[u64]) -> u64 {
    values
        .iter()
        .map(|value| u128::from(*value))
        .sum::<u128>()
        .checked_div(values.len().max(1) as u128)
        .unwrap_or(0)
        .min(u128::from(u64::MAX)) as u64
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
    fn evaluation_is_reproducible_except_measured_overhead() {
        let dataset = EvaluationDataset::synthetic(7, 60);
        let mut first = evaluate_dataset(&dataset).unwrap();
        let mut second = evaluate_dataset(&dataset).unwrap();
        for report in first.iter_mut().chain(second.iter_mut()) {
            report.metrics.mean_scheduling_overhead_ns = 0;
        }
        assert_eq!(first, second);
        assert_eq!(first.len(), EvaluationPolicy::ALL.len());
        assert!(first.iter().all(|report| report.metrics.makespan_ms > 0));
        assert!(
            first
                .iter()
                .all(|report| report.metrics.evaluated_operations == 40)
        );
    }

    #[test]
    fn training_and_evaluation_partitions_must_both_exist() {
        let mut dataset = EvaluationDataset::synthetic(1, 20);
        dataset.training_operation_count = dataset.operation_ids().len() as u64;
        assert!(dataset.validate().is_err());
    }
}
