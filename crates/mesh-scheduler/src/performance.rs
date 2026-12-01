use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::ResourceVector;

pub const PERFORMANCE_RECORD_SCHEMA_VERSION: u32 = 1;
const FEATURE_COUNT: usize = 6;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ThermalState {
    Nominal,
    Warm,
    Throttled,
    #[default]
    Unknown,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PowerState {
    Ac,
    Battery,
    PowerSaver,
    #[default]
    Unknown,
}

/// Stable, privacy-conscious hardware features used by the lightweight model.
/// Callers choose the fingerprint ID; it should change when materially relevant
/// hardware or firmware changes.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct HardwareFingerprint {
    pub id: String,
    pub architecture: String,
    pub cpu_cores: u32,
    pub memory_bytes: u64,
    pub accelerator: Option<String>,
    /// Relative calibration where 1000 is the workload baseline.
    pub calibration_milli: u32,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PerformanceRecord {
    pub schema_version: u32,
    /// Identifies equivalent alternatives for one logical operation in datasets.
    pub operation_id: String,
    pub observed_at_ms: u64,
    pub task_family: String,
    pub input_dimensions: Vec<u64>,
    pub input_artifact_sizes: Vec<u64>,
    /// Encoded bytes transferred while staging this attempt; zero is a cache hit.
    pub input_bytes_transferred: u64,
    pub output_bytes: u64,
    /// Task-family reference duration at calibration 1000, known before execution.
    pub calibration_baseline_ms: u64,
    pub worker_id: String,
    pub hardware: HardwareFingerprint,
    pub backend: String,
    pub allocated_resources: ResourceVector,
    pub queue_delay_ms: u64,
    pub data_staging_ms: u64,
    pub execution_ms: u64,
    pub output_transfer_ms: u64,
    pub peak_memory_bytes: Option<u64>,
    pub thermal_state: Option<ThermalState>,
    pub power_state: Option<PowerState>,
    /// Busy resource fraction at dispatch, in thousandths.
    pub utilization_milli: Option<u32>,
    pub succeeded: bool,
}

impl PerformanceRecord {
    pub fn validate(&self) -> Result<(), String> {
        if self.schema_version != PERFORMANCE_RECORD_SCHEMA_VERSION {
            return Err(format!(
                "unsupported performance record schema {}; expected {}",
                self.schema_version, PERFORMANCE_RECORD_SCHEMA_VERSION
            ));
        }
        if self.operation_id.is_empty()
            || self.task_family.is_empty()
            || self.worker_id.is_empty()
            || self.hardware.id.is_empty()
            || self.backend.is_empty()
        {
            return Err(
                "operation, task family, worker, hardware, and backend IDs are required".into(),
            );
        }
        if self.hardware.calibration_milli == 0 {
            return Err("hardware calibration must be positive".into());
        }
        if self.utilization_milli.is_some_and(|value| value > 1000) {
            return Err("utilization_milli must be at most 1000".into());
        }
        Ok(())
    }

    pub fn total_completion_ms(&self) -> u64 {
        self.queue_delay_ms
            .saturating_add(self.data_staging_ms)
            .saturating_add(self.execution_ms)
            .saturating_add(self.output_transfer_ms)
    }

    pub fn as_query(&self) -> PredictionQuery {
        PredictionQuery {
            task_family: self.task_family.clone(),
            input_dimensions: self.input_dimensions.clone(),
            input_artifact_sizes: self.input_artifact_sizes.clone(),
            missing_input_bytes: self.input_bytes_transferred,
            expected_output_bytes: self.output_bytes,
            worker_id: self.worker_id.clone(),
            hardware: self.hardware.clone(),
            backend: self.backend.clone(),
            allocated_resources: self.allocated_resources,
            queued_work_ms: self.queue_delay_ms,
            input_bytes_per_second: 0,
            output_bytes_per_second: 0,
            current_utilization_milli: self.utilization_milli.unwrap_or(0),
            thermal_state: self.thermal_state.unwrap_or_default(),
            power_state: self.power_state.unwrap_or_default(),
            baseline_execution_ms: self.calibration_baseline_ms.max(1),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PredictionQuery {
    pub task_family: String,
    pub input_dimensions: Vec<u64>,
    pub input_artifact_sizes: Vec<u64>,
    pub missing_input_bytes: u64,
    pub expected_output_bytes: u64,
    pub worker_id: String,
    pub hardware: HardwareFingerprint,
    pub backend: String,
    pub allocated_resources: ResourceVector,
    /// Current queue estimate supplied by the orchestrator.
    pub queued_work_ms: u64,
    /// Zero means unknown and causes the model to use observations.
    pub input_bytes_per_second: u64,
    /// Zero means unknown and causes the model to use observations.
    pub output_bytes_per_second: u64,
    pub current_utilization_milli: u32,
    pub thermal_state: ThermalState,
    pub power_state: PowerState,
    /// Task-family reference duration at calibration 1000.
    pub baseline_execution_ms: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PredictionMethod {
    CalibrationBaseline,
    HistoricalAverage,
    ExponentiallyWeightedMovingAverage,
    InputSizeRegression,
    HardwareFeatureRegression,
    UncertaintyAware,
}

impl PredictionMethod {
    pub const ALL: [Self; 6] = [
        Self::CalibrationBaseline,
        Self::HistoricalAverage,
        Self::ExponentiallyWeightedMovingAverage,
        Self::InputSizeRegression,
        Self::HardwareFeatureRegression,
        Self::UncertaintyAware,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::CalibrationBaseline => "calibration-baseline",
            Self::HistoricalAverage => "historical-average",
            Self::ExponentiallyWeightedMovingAverage => "ewma",
            Self::InputSizeRegression => "input-size-regression",
            Self::HardwareFeatureRegression => "hardware-feature-regression",
            Self::UncertaintyAware => "uncertainty-aware",
        }
    }
}

impl std::str::FromStr for PredictionMethod {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|method| method.name() == value)
            .ok_or_else(|| format!("unknown prediction method {value:?}"))
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RuntimePrediction {
    pub method: PredictionMethod,
    pub samples: u64,
    pub queue_delay_ms: u64,
    pub input_transfer_ms: u64,
    pub execution_ms: u64,
    pub output_transfer_ms: u64,
    pub expected_completion_ms: u64,
    pub uncertainty_ms: u64,
    pub conservative_completion_ms: u64,
    pub confidence_ppm: u32,
    pub unfamiliar: bool,
    pub explanation: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ModelConfig {
    /// EWMA weight assigned to the newest observation.
    pub ewma_alpha_milli: u32,
    pub min_regression_samples: u64,
    /// Standard deviations added to the conservative estimate.
    pub uncertainty_z_milli: u32,
    /// Inflate uncertainty when recent EWMA differs this much from the full mean.
    pub drift_threshold_milli: u32,
}

impl Default for ModelConfig {
    fn default() -> Self {
        Self {
            ewma_alpha_milli: 250,
            min_regression_samples: 4,
            uncertainty_z_milli: 2_000,
            drift_threshold_milli: 250,
        }
    }
}

#[derive(Clone, Debug, Default)]
struct RunningStats {
    count: u64,
    mean: f64,
    m2: f64,
    ewma: f64,
}

impl RunningStats {
    fn observe(&mut self, value: f64, alpha: f64) {
        self.count = self.count.saturating_add(1);
        let delta = value - self.mean;
        self.mean += delta / self.count as f64;
        self.m2 += delta * (value - self.mean);
        self.ewma = if self.count == 1 {
            value
        } else {
            alpha * value + (1.0 - alpha) * self.ewma
        };
    }

    fn stddev(&self) -> f64 {
        if self.count < 2 {
            self.mean.max(1.0)
        } else {
            (self.m2 / (self.count - 1) as f64).max(0.0).sqrt()
        }
    }
}

#[derive(Clone, Debug, Default)]
struct SimpleRegression {
    count: u64,
    sum_x: f64,
    sum_y: f64,
    sum_xx: f64,
    sum_xy: f64,
    residuals: RunningStats,
}

impl SimpleRegression {
    fn predict(&self, x: f64) -> Option<f64> {
        if self.count < 2 {
            return None;
        }
        let n = self.count as f64;
        let denominator = n * self.sum_xx - self.sum_x * self.sum_x;
        if denominator.abs() < f64::EPSILON {
            return None;
        }
        let slope = (n * self.sum_xy - self.sum_x * self.sum_y) / denominator;
        let intercept = (self.sum_y - slope * self.sum_x) / n;
        Some((intercept + slope * x).max(1.0))
    }

    fn observe(&mut self, x: f64, y: f64, alpha: f64) {
        if let Some(predicted) = self.predict(x) {
            self.residuals.observe((y - predicted).abs(), alpha);
        }
        self.count = self.count.saturating_add(1);
        self.sum_x += x;
        self.sum_y += y;
        self.sum_xx += x * x;
        self.sum_xy += x * y;
    }
}

#[derive(Clone, Debug)]
struct FeatureRegression {
    count: u64,
    xtx: [[f64; FEATURE_COUNT]; FEATURE_COUNT],
    xty: [f64; FEATURE_COUNT],
    residuals: RunningStats,
}

impl Default for FeatureRegression {
    fn default() -> Self {
        Self {
            count: 0,
            xtx: [[0.0; FEATURE_COUNT]; FEATURE_COUNT],
            xty: [0.0; FEATURE_COUNT],
            residuals: RunningStats::default(),
        }
    }
}

impl FeatureRegression {
    fn coefficients(&self) -> Option<[f64; FEATURE_COUNT]> {
        if self.count < FEATURE_COUNT as u64 {
            return None;
        }
        let mut matrix = [[0.0; FEATURE_COUNT + 1]; FEATURE_COUNT];
        for (row, values) in matrix.iter_mut().enumerate() {
            values[..FEATURE_COUNT].copy_from_slice(&self.xtx[row]);
            values[row] += 1.0e-6;
            values[FEATURE_COUNT] = self.xty[row];
        }
        for pivot in 0..FEATURE_COUNT {
            let best = (pivot..FEATURE_COUNT)
                .max_by(|a, b| matrix[*a][pivot].abs().total_cmp(&matrix[*b][pivot].abs()))?;
            if matrix[best][pivot].abs() < 1.0e-9 {
                return None;
            }
            matrix.swap(pivot, best);
            let divisor = matrix[pivot][pivot];
            for value in &mut matrix[pivot][pivot..] {
                *value /= divisor;
            }
            let pivot_values = matrix[pivot];
            for (row, row_values) in matrix.iter_mut().enumerate() {
                if row == pivot {
                    continue;
                }
                let factor = row_values[pivot];
                for (column, value) in row_values.iter_mut().enumerate().skip(pivot) {
                    *value -= factor * pivot_values[column];
                }
            }
        }
        Some(std::array::from_fn(|row| matrix[row][FEATURE_COUNT]))
    }

    fn predict(&self, features: [f64; FEATURE_COUNT]) -> Option<f64> {
        self.coefficients().map(|coefficients| {
            coefficients
                .iter()
                .zip(features)
                .map(|(coefficient, feature)| coefficient * feature)
                .sum::<f64>()
                .exp_m1()
                .max(1.0)
        })
    }

    fn observe(&mut self, features: [f64; FEATURE_COUNT], y: f64, alpha: f64) {
        if let Some(predicted) = self.predict(features) {
            self.residuals.observe((y - predicted).abs(), alpha);
        }
        self.count = self.count.saturating_add(1);
        let target = y.ln_1p();
        for row in 0..FEATURE_COUNT {
            self.xty[row] += features[row] * target;
            for column in 0..FEATURE_COUNT {
                self.xtx[row][column] += features[row] * features[column];
            }
        }
    }
}

#[derive(Clone, Debug, Default)]
struct ComponentStats {
    execution: RunningStats,
    queue: RunningStats,
    staging: RunningStats,
    output: RunningStats,
    input_regression: SimpleRegression,
}

type ExactKey = (String, String, String, String);
type FamilyBackendKey = (String, String);

/// Bounded-state online model. It retains sufficient statistics, not raw
/// observations, so update and prediction costs do not grow with history.
#[derive(Clone, Debug)]
pub struct OnlinePerformanceModel {
    config: ModelConfig,
    exact: BTreeMap<ExactKey, ComponentStats>,
    hardware: BTreeMap<FamilyBackendKey, FeatureRegression>,
    rejected_records: u64,
}

impl Default for OnlinePerformanceModel {
    fn default() -> Self {
        Self::new(ModelConfig::default())
    }
}

impl OnlinePerformanceModel {
    pub fn new(config: ModelConfig) -> Self {
        Self {
            config,
            exact: BTreeMap::new(),
            hardware: BTreeMap::new(),
            rejected_records: 0,
        }
    }

    pub fn observe(&mut self, record: &PerformanceRecord) -> Result<(), String> {
        record.validate()?;
        if !record.succeeded {
            self.rejected_records = self.rejected_records.saturating_add(1);
            return Ok(());
        }
        let alpha = f64::from(self.config.ewma_alpha_milli.min(1000)) / 1000.0;
        let key = (
            record.task_family.clone(),
            record.worker_id.clone(),
            record.hardware.id.clone(),
            record.backend.clone(),
        );
        let stats = self.exact.entry(key).or_default();
        stats
            .execution
            .observe(record.execution_ms.max(1) as f64, alpha);
        stats.queue.observe(record.queue_delay_ms as f64, alpha);
        stats.staging.observe(record.data_staging_ms as f64, alpha);
        stats
            .output
            .observe(record.output_transfer_ms as f64, alpha);
        stats.input_regression.observe(
            input_scale(&record.input_dimensions, &record.input_artifact_sizes),
            record.execution_ms.max(1) as f64,
            alpha,
        );
        let features = features(
            &record.input_dimensions,
            &record.input_artifact_sizes,
            &record.hardware,
            record.allocated_resources,
            record.utilization_milli.unwrap_or(0),
        );
        self.hardware
            .entry((record.task_family.clone(), record.backend.clone()))
            .or_default()
            .observe(features, record.execution_ms.max(1) as f64, alpha);
        Ok(())
    }

    pub fn predict(&self, query: &PredictionQuery) -> RuntimePrediction {
        self.predict_with_method(query, PredictionMethod::UncertaintyAware)
    }

    pub fn predict_with_method(
        &self,
        query: &PredictionQuery,
        requested: PredictionMethod,
    ) -> RuntimePrediction {
        let key = (
            query.task_family.clone(),
            query.worker_id.clone(),
            query.hardware.id.clone(),
            query.backend.clone(),
        );
        let exact = self.exact.get(&key);
        let sample_count = exact.map_or(0, |stats| stats.execution.count);
        let baseline = calibrated_baseline(query);
        let hardware = self
            .hardware
            .get(&(query.task_family.clone(), query.backend.clone()));
        let size_prediction = exact.and_then(|stats| {
            (stats.input_regression.count >= self.config.min_regression_samples)
                .then(|| {
                    stats.input_regression.predict(input_scale(
                        &query.input_dimensions,
                        &query.input_artifact_sizes,
                    ))
                })
                .flatten()
        });
        let hardware_prediction = hardware.and_then(|regression| {
            (regression.count >= self.config.min_regression_samples.max(FEATURE_COUNT as u64))
                .then(|| {
                    regression.predict(features(
                        &query.input_dimensions,
                        &query.input_artifact_sizes,
                        &query.hardware,
                        query.allocated_resources,
                        query.current_utilization_milli,
                    ))
                })
                .flatten()
        });
        let (method, execution, residual) = match requested {
            PredictionMethod::CalibrationBaseline => {
                (PredictionMethod::CalibrationBaseline, baseline, baseline)
            }
            PredictionMethod::HistoricalAverage => exact.map_or(
                (PredictionMethod::CalibrationBaseline, baseline, baseline),
                |stats| {
                    (
                        PredictionMethod::HistoricalAverage,
                        stats.execution.mean,
                        stats.execution.stddev(),
                    )
                },
            ),
            PredictionMethod::ExponentiallyWeightedMovingAverage => exact.map_or(
                (PredictionMethod::CalibrationBaseline, baseline, baseline),
                |stats| {
                    (
                        PredictionMethod::ExponentiallyWeightedMovingAverage,
                        stats.execution.ewma,
                        stats.execution.stddev(),
                    )
                },
            ),
            PredictionMethod::InputSizeRegression => size_prediction.map_or_else(
                || ewma_or_baseline(exact, baseline),
                |prediction| {
                    (
                        PredictionMethod::InputSizeRegression,
                        prediction,
                        exact
                            .map(|stats| stats.input_regression.residuals.mean)
                            .unwrap_or(prediction),
                    )
                },
            ),
            PredictionMethod::HardwareFeatureRegression => hardware_prediction.map_or_else(
                || {
                    size_prediction.map_or_else(
                        || ewma_or_baseline(exact, baseline),
                        |value| {
                            (
                                PredictionMethod::InputSizeRegression,
                                value,
                                exact.map_or(value, |stats| stats.input_regression.residuals.mean),
                            )
                        },
                    )
                },
                |prediction| {
                    (
                        PredictionMethod::HardwareFeatureRegression,
                        prediction,
                        hardware
                            .map(|regression| regression.residuals.mean)
                            .unwrap_or(prediction),
                    )
                },
            ),
            PredictionMethod::UncertaintyAware => hardware_prediction.map_or_else(
                || {
                    size_prediction.map_or_else(
                        || ewma_or_baseline(exact, baseline),
                        |value| {
                            (
                                PredictionMethod::InputSizeRegression,
                                value,
                                exact.map_or(value, |stats| stats.input_regression.residuals.mean),
                            )
                        },
                    )
                },
                |prediction| {
                    (
                        PredictionMethod::HardwareFeatureRegression,
                        prediction,
                        hardware
                            .map(|regression| regression.residuals.mean)
                            .unwrap_or(prediction),
                    )
                },
            ),
        };
        let queue = query.queued_work_ms;
        let input = transfer_prediction(
            query.missing_input_bytes,
            query.input_bytes_per_second,
            exact.map(|stats| &stats.staging),
        );
        let output = transfer_prediction(
            query.expected_output_bytes,
            query.output_bytes_per_second,
            exact.map(|stats| &stats.output),
        );
        let execution = finite_ms(execution);
        let expected = queue
            .saturating_add(input)
            .saturating_add(execution)
            .saturating_add(output);
        let unfamiliar = sample_count < self.config.min_regression_samples;
        let drift = exact.is_some_and(|stats| {
            stats.execution.count > 2
                && relative_difference(stats.execution.ewma, stats.execution.mean)
                    > f64::from(self.config.drift_threshold_milli) / 1000.0
        });
        let transfer_uncertainty = exact.map_or(
            queue.saturating_add(input).saturating_add(output),
            |stats| {
                finite_ms(stats.queue.stddev() + stats.staging.stddev() + stats.output.stddev())
            },
        );
        let mut uncertainty = finite_ms(residual).saturating_add(transfer_uncertainty);
        if unfamiliar {
            uncertainty = uncertainty.max(expected);
        }
        if drift {
            uncertainty = uncertainty.saturating_mul(3).div_ceil(2);
        }
        let conservative = expected.saturating_add(
            uncertainty
                .saturating_mul(u64::from(self.config.uncertainty_z_milli))
                .div_ceil(1000),
        );
        let confidence_ppm = if unfamiliar {
            (sample_count.saturating_mul(1_000_000) / self.config.min_regression_samples.max(1))
                as u32
        } else {
            let relative = uncertainty.saturating_mul(1_000_000) / expected.max(1);
            1_000_000u32.saturating_sub(relative.min(1_000_000) as u32)
        };
        RuntimePrediction {
            method,
            samples: sample_count,
            queue_delay_ms: queue,
            input_transfer_ms: input,
            execution_ms: execution,
            output_transfer_ms: output,
            expected_completion_ms: expected,
            uncertainty_ms: uncertainty,
            conservative_completion_ms: conservative,
            confidence_ppm,
            unfamiliar,
            explanation: format!(
                "{} from {} matching samples; total={}ms = queue {} + input {} + execution {} + output {}, uncertainty={}ms{}",
                method.name(),
                sample_count,
                expected,
                queue,
                input,
                execution,
                output,
                uncertainty,
                if drift {
                    "; recent sustained-performance drift detected"
                } else {
                    ""
                }
            ),
        }
    }

    pub fn sample_count(&self, query: &PredictionQuery) -> u64 {
        self.exact
            .get(&(
                query.task_family.clone(),
                query.worker_id.clone(),
                query.hardware.id.clone(),
                query.backend.clone(),
            ))
            .map_or(0, |stats| stats.execution.count)
    }
}

fn ewma_or_baseline(exact: Option<&ComponentStats>, baseline: f64) -> (PredictionMethod, f64, f64) {
    exact.map_or(
        (PredictionMethod::CalibrationBaseline, baseline, baseline),
        |stats| {
            (
                PredictionMethod::ExponentiallyWeightedMovingAverage,
                stats.execution.ewma,
                stats.execution.stddev(),
            )
        },
    )
}

fn calibrated_baseline(query: &PredictionQuery) -> f64 {
    let calibration = f64::from(query.hardware.calibration_milli.max(1));
    let utilization = 1.0 + f64::from(query.current_utilization_milli.min(1000)) / 2000.0;
    let thermal = match query.thermal_state {
        ThermalState::Throttled => 1.5,
        ThermalState::Warm => 1.1,
        ThermalState::Nominal | ThermalState::Unknown => 1.0,
    };
    let power = match query.power_state {
        PowerState::PowerSaver => 1.25,
        PowerState::Battery => 1.1,
        PowerState::Ac | PowerState::Unknown => 1.0,
    };
    query.baseline_execution_ms.max(1) as f64 * 1000.0 / calibration * utilization * thermal * power
}

fn input_scale(dimensions: &[u64], artifact_sizes: &[u64]) -> f64 {
    let work = dimensions
        .iter()
        .copied()
        .fold(1u128, |product, value| {
            product.saturating_mul(u128::from(value.max(1)))
        })
        .min(u128::from(u64::MAX)) as u64;
    let bytes = artifact_sizes.iter().copied().sum::<u64>();
    (work as f64).ln_1p() + (bytes as f64).ln_1p()
}

fn features(
    dimensions: &[u64],
    artifact_sizes: &[u64],
    hardware: &HardwareFingerprint,
    resources: ResourceVector,
    utilization_milli: u32,
) -> [f64; FEATURE_COUNT] {
    let work = dimensions
        .iter()
        .copied()
        .fold(1u128, |product, value| {
            product.saturating_mul(u128::from(value.max(1)))
        })
        .min(u128::from(u64::MAX)) as u64;
    let bytes = artifact_sizes.iter().copied().sum::<u64>();
    [
        1.0,
        (work as f64).ln_1p(),
        (bytes as f64).ln_1p(),
        1000.0 / f64::from(hardware.calibration_milli.max(1)),
        f64::from(resources.cpu.max(1)).ln_1p(),
        f64::from(utilization_milli.min(1000)) / 1000.0,
    ]
}

fn transfer_prediction(bytes: u64, rate: u64, stats: Option<&RunningStats>) -> u64 {
    if bytes == 0 {
        return 0;
    }
    if rate > 0 {
        return bytes.saturating_mul(1000).div_ceil(rate);
    }
    stats.map_or(0, |values| {
        if values.ewma.is_finite() && values.ewma > 0.0 {
            values.ewma.round().min(u64::MAX as f64) as u64
        } else {
            0
        }
    })
}

fn relative_difference(a: f64, b: f64) -> f64 {
    (a - b).abs() / b.abs().max(1.0)
}

fn finite_ms(value: f64) -> u64 {
    if value.is_finite() && value > 0.0 {
        value.round().min(u64::MAX as f64) as u64
    } else {
        1
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ExplorationConfig {
    /// At most one exploration choice per this many decisions. Zero disables it.
    pub every_n_decisions: u64,
    pub minimum_samples: u64,
    /// Exploration may not exceed this multiple of the best expected duration.
    pub max_expected_slowdown_milli: u32,
}

impl Default for ExplorationConfig {
    fn default() -> Self {
        Self {
            every_n_decisions: 10,
            minimum_samples: 2,
            max_expected_slowdown_milli: 1_500,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PerformanceCandidate {
    pub worker_id: String,
    pub backend: String,
    pub query: PredictionQuery,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PerformanceSelection {
    pub worker_id: String,
    pub backend: String,
    pub prediction: RuntimePrediction,
    pub explored: bool,
}

#[derive(Clone, Debug)]
pub struct OnlineSelector {
    model: OnlinePerformanceModel,
    exploration: ExplorationConfig,
    decisions: u64,
}

impl OnlineSelector {
    pub fn new(model: OnlinePerformanceModel, exploration: ExplorationConfig) -> Self {
        Self {
            model,
            exploration,
            decisions: 0,
        }
    }

    pub fn model(&self) -> &OnlinePerformanceModel {
        &self.model
    }

    pub fn observe(&mut self, record: &PerformanceRecord) -> Result<(), String> {
        self.model.observe(record)
    }

    pub fn select(&mut self, candidates: &[PerformanceCandidate]) -> Option<PerformanceSelection> {
        let mut ranked: Vec<_> = candidates
            .iter()
            .filter(|candidate| {
                candidate.worker_id == candidate.query.worker_id
                    && candidate.backend == candidate.query.backend
            })
            .map(|candidate| (candidate, self.model.predict(&candidate.query)))
            .collect();
        ranked.sort_by(|(a, ap), (b, bp)| {
            ap.conservative_completion_ms
                .cmp(&bp.conservative_completion_ms)
                .then_with(|| a.worker_id.cmp(&b.worker_id))
                .then_with(|| a.backend.cmp(&b.backend))
        });
        let (_, best_prediction) = ranked.first()?;
        self.decisions = self.decisions.saturating_add(1);
        let explore = self.exploration.every_n_decisions > 0
            && self
                .decisions
                .is_multiple_of(self.exploration.every_n_decisions);
        let selected = if explore {
            let limit = best_prediction
                .expected_completion_ms
                .saturating_mul(u64::from(self.exploration.max_expected_slowdown_milli))
                .div_ceil(1000);
            ranked
                .iter()
                .filter(|(candidate, prediction)| {
                    self.model.sample_count(&candidate.query) < self.exploration.minimum_samples
                        && prediction.expected_completion_ms <= limit
                })
                .min_by(|(a, _), (b, _)| {
                    self.model
                        .sample_count(&a.query)
                        .cmp(&self.model.sample_count(&b.query))
                        .then_with(|| a.worker_id.cmp(&b.worker_id))
                        .then_with(|| a.backend.cmp(&b.backend))
                })
                .cloned()
                .map(|value| (value, true))
                .unwrap_or((ranked[0].clone(), false))
        } else {
            (ranked[0].clone(), false)
        };
        let ((candidate, prediction), explored) = selected;
        Some(PerformanceSelection {
            worker_id: candidate.worker_id.clone(),
            backend: candidate.backend.clone(),
            prediction,
            explored,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(worker: &str, backend: &str, size: u64, duration: u64) -> PerformanceRecord {
        PerformanceRecord {
            schema_version: PERFORMANCE_RECORD_SCHEMA_VERSION,
            operation_id: format!("{worker}-{size}"),
            observed_at_ms: size,
            task_family: "matmul".into(),
            input_dimensions: vec![size, size],
            input_artifact_sizes: vec![size * 8],
            input_bytes_transferred: size * 8,
            output_bytes: size * 4,
            calibration_baseline_ms: 100,
            worker_id: worker.into(),
            hardware: HardwareFingerprint {
                id: worker.into(),
                architecture: "x86_64".into(),
                cpu_cores: 8,
                memory_bytes: 16 << 30,
                accelerator: None,
                calibration_milli: if worker == "fast" { 2_000 } else { 1_000 },
            },
            backend: backend.into(),
            allocated_resources: ResourceVector {
                cpu: 2,
                memory_bytes: 1024,
                ..ResourceVector::default()
            },
            queue_delay_ms: 5,
            data_staging_ms: 3,
            execution_ms: duration,
            output_transfer_ms: 2,
            peak_memory_bytes: Some(512),
            thermal_state: Some(ThermalState::Nominal),
            power_state: Some(PowerState::Ac),
            utilization_milli: Some(100),
            succeeded: true,
        }
    }

    #[test]
    fn validates_schema_and_updates_all_prediction_stages() {
        let mut model = OnlinePerformanceModel::default();
        let mut invalid = record("fast", "native", 10, 50);
        invalid.schema_version = 99;
        assert!(model.observe(&invalid).is_err());
        for size in 10..20 {
            model
                .observe(&record("fast", "native", size, size * 5))
                .unwrap();
        }
        let query = record("fast", "native", 25, 125).as_query();
        for method in PredictionMethod::ALL {
            let prediction = model.predict_with_method(&query, method);
            assert!(prediction.expected_completion_ms > 0);
            assert!(prediction.conservative_completion_ms >= prediction.expected_completion_ms);
        }
        assert!(!model.predict(&query).unfamiliar);
    }

    #[test]
    fn ewma_adapts_and_drift_inflates_uncertainty() {
        let mut model = OnlinePerformanceModel::new(ModelConfig {
            min_regression_samples: 100,
            ..ModelConfig::default()
        });
        for index in 0..8 {
            model
                .observe(&record("slow", "native", index + 1, 100))
                .unwrap();
        }
        let query = record("slow", "native", 20, 100).as_query();
        let before =
            model.predict_with_method(&query, PredictionMethod::ExponentiallyWeightedMovingAverage);
        for index in 8..16 {
            model
                .observe(&record("slow", "native", index + 1, 300))
                .unwrap();
        }
        let after =
            model.predict_with_method(&query, PredictionMethod::ExponentiallyWeightedMovingAverage);
        assert!(after.execution_ms > before.execution_ms);
        assert!(after.uncertainty_ms > 0);
    }

    #[test]
    fn exploration_is_bounded_and_deterministic() {
        let model = OnlinePerformanceModel::default();
        let mut selector = OnlineSelector::new(
            model,
            ExplorationConfig {
                every_n_decisions: 1,
                minimum_samples: 2,
                max_expected_slowdown_milli: 2_000,
            },
        );
        let candidates = ["b", "a"].map(|worker| {
            let query = record(worker, "native", 10, 100).as_query();
            PerformanceCandidate {
                worker_id: worker.into(),
                backend: "native".into(),
                query,
            }
        });
        let selected = selector.select(&candidates).unwrap();
        assert_eq!(selected.worker_id, "a");
        assert!(selected.explored);
    }
}
