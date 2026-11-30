//! Deterministic scheduling policies independent of controller orchestration.

mod array;
mod implementation;
mod policy;
mod simulator;

pub use array::{ArrayItem, ArrayProgress, LazyTaskArray};
pub use implementation::{
    Implementation, ImplementationSelection, ImplementationWorker, select_implementation,
};
pub use policy::{
    Algorithm, DataLocality, DependencyMap, ExecutionHistory, Locality, PendingTask,
    PlacementDecision, ResourceVector, RunningTask, SchedulerInput, SchedulingPolicy, Statistics,
    UserPolicy, Worker, WorkerStatistics, estimate_transfer_ms,
};
pub use simulator::{SimulationConfig, SimulationMetrics, SimulationReport, Workload, simulate};
