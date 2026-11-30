//! Deterministic scheduling policies independent of controller orchestration.

mod array;
mod energy;
mod energy_evaluation;
mod evaluation;
pub use energy::{
    Admission, EnergyCandidate, EnergyConfig, EnergyDecision, EnergyPrediction, EnergyScheduler,
    OptimizationMode, ResourcePolicy, UnknownTelemetryPolicy,
};
pub use energy_evaluation::{
    EnergyAlternative, EnergyDataset, EnergyEvaluationReport, EnergyTrial, MeasuredEnergy,
    evaluate_energy,
};
mod implementation;
mod performance;
mod policy;
mod simulator;

pub use array::{ArrayItem, ArrayProgress, LazyTaskArray};
pub use evaluation::{
    EVALUATION_DATASET_SCHEMA_VERSION, EvaluationDataset, EvaluationMetrics, EvaluationPolicy,
    EvaluationReport, evaluate_dataset,
};
pub use implementation::{
    Implementation, ImplementationSelection, ImplementationWorker, select_implementation,
};
pub use performance::{
    ExplorationConfig, HardwareFingerprint, ModelConfig, OnlinePerformanceModel, OnlineSelector,
    PERFORMANCE_RECORD_SCHEMA_VERSION, PerformanceCandidate, PerformanceRecord,
    PerformanceSelection, PowerState, PredictionMethod, PredictionQuery, RuntimePrediction,
    ThermalState,
};
pub use policy::{
    Algorithm, DataLocality, DependencyMap, ExecutionHistory, Locality, PendingTask,
    PlacementDecision, ResourceVector, RunningTask, SchedulerInput, SchedulingPolicy, Statistics,
    UserPolicy, Worker, WorkerStatistics, estimate_transfer_ms,
};
pub use simulator::{SimulationConfig, SimulationMetrics, SimulationReport, Workload, simulate};
