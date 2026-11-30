//! Controlled, non-overlapping trace replay. Counterfactual thermal trajectories
//! are fixed inputs, so replay is not evidence of physical policy energy savings.
use crate::{EnergyCandidate, EnergyConfig, EnergyScheduler, OptimizationMode};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MeasuredEnergy {
    pub joules: f64,
    pub source: String,
    pub scope: String,
    pub uncertainty_joules: Option<f64>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EnergyAlternative {
    pub candidate: EnergyCandidate,
    pub observed_execution_ms: u64,
    /// Only calibrated instrument data belongs here, never a TDP or configured-power estimate.
    pub measured_energy: Option<MeasuredEnergy>,
    pub responsiveness_probe_p95_ms: Option<f64>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EnergyTrial {
    pub operation_id: String,
    pub task_class: String,
    pub available_at_unix_ms: u64,
    pub alternatives: Vec<EnergyAlternative>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EnergyDataset {
    pub schema_version: u32,
    pub provenance: String,
    pub simulated: bool,
    pub config: EnergyConfig,
    pub trials: Vec<EnergyTrial>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct EnergyEvaluationReport {
    pub mode: OptimizationMode,
    pub simulated: bool,
    pub provenance: String,
    pub completed: u64,
    pub paused: u64,
    pub observed_execution_ms: u64,
    pub throughput_tasks_per_second: f64,
    pub cold_start_throughput_tasks_per_second: Option<f64>,
    pub sustained_throughput_tasks_per_second: Option<f64>,
    pub degraded_decisions: u64,
    pub worker_switches: u64,
    pub hysteresis_retained_decisions: u64,
    pub measured_energy_tasks: u64,
    /// None unless every completed task has comparable instrumentation.
    pub measured_total_joules: Option<f64>,
    pub measured_energy_scope: Option<String>,
    pub measured_energy_sources: BTreeSet<String>,
    /// Conservative sum of supplied absolute instrument errors; unknown if any are missing.
    pub measured_total_uncertainty_joules: Option<f64>,
    pub measured_joules_per_task: Option<f64>,
    /// Throughput/watts is equivalent to completed tasks/joules for the same window.
    pub measured_tasks_per_joule: Option<f64>,
    pub estimated_total_joules: Option<f64>,
    pub responsiveness_probe_mean_p95_ms: Option<f64>,
    pub unavailable_telemetry: BTreeSet<String>,
    pub estimated_telemetry: BTreeSet<String>,
    pub uncertainty: String,
}
impl EnergyDataset {
    pub fn synthetic(count: u64, seed: u64) -> Self {
        use mesh_hardware::{DeviceValue, PowerSource, Reading, Telemetry, ThermalLevel};
        let mut config = EnergyConfig::default();
        for (id, watts) in [("passive", 12.0), ("workstation", 90.0)] {
            config.workers.insert(
                id.into(),
                crate::ResourcePolicy {
                    estimated_active_watts: Some(watts),
                    ..crate::ResourcePolicy::default()
                },
            );
        }
        let trials = (0..count)
            .map(|n| {
                let now = 1_000_000 + n * 10_000;
                let hot = n >= count / 3 && n < count * 2 / 3;
                let alternatives = [
                    (
                        "passive",
                        if hot { 1600 } else { 500 },
                        if hot { 87.0 } else { 50.0 },
                    ),
                    ("workstation", 400, 55.0),
                ]
                .into_iter()
                .map(|(id, base, temp)| {
                    let observed =
                        base + ((n.wrapping_mul(6364136223846793005).wrapping_add(seed)) % 51);
                    EnergyAlternative {
                        candidate: EnergyCandidate {
                            worker_id: id.into(),
                            telemetry: Some(Telemetry {
                                sampled_at_unix_ms: now,
                                power_source: Reading::estimated(
                                    PowerSource::Ac,
                                    "synthetic scenario",
                                    "simulated power source, not a measurement",
                                ),
                                thermal_state: Reading::estimated(
                                    if hot && id == "passive" {
                                        ThermalLevel::Serious
                                    } else {
                                        ThermalLevel::Nominal
                                    },
                                    "synthetic scenario",
                                    "simulated severity, not a measurement",
                                ),
                                temperature_celsius: Reading::estimated(
                                    vec![DeviceValue {
                                        id: "simulated CPU".into(),
                                        value: temp,
                                    }],
                                    "synthetic scenario",
                                    "simulated temperature, not a measurement",
                                ),
                                ..Telemetry::default()
                            }),
                            cpu_capacity: 8,
                            active_cpu_slots: 0,
                            requested_cpu_slots: 1,
                            gpu_workload: false,
                            active_tasks: 0,
                            baseline_execution_ms: base.min(500),
                            transfer_ms: 0,
                        },
                        observed_execution_ms: observed,
                        measured_energy: None,
                        responsiveness_probe_p95_ms: None,
                    }
                })
                .collect();
                EnergyTrial {
                    operation_id: format!("operation-{n}"),
                    task_class: "controlled-unit-task".into(),
                    available_at_unix_ms: now,
                    alternatives,
                }
            })
            .collect();
        Self {
            schema_version: 1,
            provenance: format!(
                "synthetic energy trace v1 seed={seed}; fixed thermal trajectories, no physical energy measurements"
            ),
            simulated: true,
            config,
            trials,
        }
    }
    fn validate(&self) -> Result<(), String> {
        if self.schema_version != 1
            || self.provenance.is_empty()
            || self.trials.is_empty()
            || self.trials.len() > 1_000_000
        {
            return Err("invalid energy dataset schema, provenance or trial count".into());
        }
        self.config.validate()?;
        let mut ids = BTreeSet::new();
        let mut previous_end = 0u64;
        let mut scope = None;
        for trial in &self.trials {
            if trial.operation_id.is_empty()
                || trial.task_class.is_empty()
                || !ids.insert(&trial.operation_id)
                || trial.alternatives.is_empty()
                || trial.alternatives.len() > 4096
                || trial.available_at_unix_ms < previous_end
            {
                return Err("trials require unique IDs, candidates, classes, and non-overlapping chronological observation windows".into());
            }
            let mut workers = BTreeSet::new();
            let mut longest = 0u64;
            for a in &trial.alternatives {
                if a.candidate.worker_id.is_empty()
                    || !workers.insert(&a.candidate.worker_id)
                    || a.observed_execution_ms == 0
                {
                    return Err("invalid or duplicate worker outcome".into());
                }
                if let Some(t) = &a.candidate.telemetry {
                    t.validate()?;
                }
                if a.responsiveness_probe_p95_ms
                    .is_some_and(|v| !v.is_finite() || v < 0.0)
                {
                    return Err("invalid responsiveness measurement".into());
                }
                if let Some(e) = &a.measured_energy {
                    if self.simulated
                        || !e.joules.is_finite()
                        || e.joules <= 0.0
                        || e.source.is_empty()
                        || e.scope.is_empty()
                        || e.uncertainty_joules
                            .is_some_and(|v| !v.is_finite() || v < 0.0)
                    {
                        return Err("invalid physical energy instrumentation (simulated data cannot claim measurements)".into());
                    }
                    if scope.is_some_and(|s| s != e.scope) {
                        return Err("energy scopes must be comparable across alternatives".into());
                    }
                    scope = Some(e.scope.as_str());
                }
                longest = longest.max(
                    a.observed_execution_ms
                        .saturating_add(a.candidate.transfer_ms),
                );
            }
            previous_end = trial.available_at_unix_ms.saturating_add(longest);
        }
        Ok(())
    }
}
pub fn evaluate_energy(dataset: &EnergyDataset) -> Result<Vec<EnergyEvaluationReport>, String> {
    dataset.validate()?;
    OptimizationMode::ALL
        .into_iter()
        .map(|mode| evaluate_mode(dataset, mode))
        .collect()
}
fn evaluate_mode(
    dataset: &EnergyDataset,
    mode: OptimizationMode,
) -> Result<EnergyEvaluationReport, String> {
    let mut config = dataset.config.clone();
    config.mode = mode;
    let mut scheduler = EnergyScheduler::new(config)?;
    let mut report = EnergyEvaluationReport {
        mode,
        simulated: dataset.simulated,
        provenance: dataset.provenance.clone(),
        completed: 0,
        paused: 0,
        observed_execution_ms: 0,
        throughput_tasks_per_second: 0.0,
        cold_start_throughput_tasks_per_second: None,
        sustained_throughput_tasks_per_second: None,
        degraded_decisions: 0,
        worker_switches: 0,
        hysteresis_retained_decisions: 0,
        measured_energy_tasks: 0,
        measured_total_joules: None,
        measured_energy_scope: None,
        measured_energy_sources: BTreeSet::new(),
        measured_total_uncertainty_joules: None,
        measured_joules_per_task: None,
        measured_tasks_per_joule: None,
        estimated_total_joules: None,
        responsiveness_probe_mean_p95_ms: None,
        unavailable_telemetry: BTreeSet::new(),
        estimated_telemetry: BTreeSet::new(),
        uncertainty: concat!(
            "Fixed counterfactual trace replay, not a causal thermal/energy experiment. ",
            "Missing sensors/instruments remain unknown; prediction and instrument uncertainty ",
            "are unquantified unless supplied. Throughput excludes inter-trial cooldown, idle ",
            "and paused time; responsiveness is a scheduling-latency proxy, not an application UX measurement."
        ).into(),
    };
    let mut last = None;
    let mut energy = 0.0;
    let mut energy_uncertainty = Some(0.0);
    let mut estimated = 0.0;
    let mut estimates = 0;
    let mut probe = 0.0;
    let mut probes = 0;
    let (mut cold_n, mut cold_ms, mut sustained_n, mut sustained_ms) = (0u64, 0u64, 0u64, 0u64);
    for (index, trial) in dataset.trials.iter().enumerate() {
        let candidates: Vec<_> = trial
            .alternatives
            .iter()
            .map(|a| a.candidate.clone())
            .collect();
        let Some(d) = scheduler.select(trial.available_at_unix_ms, &trial.task_class, &candidates)
        else {
            report.paused += 1;
            continue;
        };
        let outcome = trial
            .alternatives
            .iter()
            .find(|a| a.candidate.worker_id == d.worker_id)
            .expect("selected candidate");
        if last.as_ref().is_some_and(|id| id != &d.worker_id) {
            report.worker_switches += 1;
        }
        last = Some(d.worker_id.clone());
        if let Some(t) = &outcome.candidate.telemetry {
            let readings = [
                ("cpu_utilization_percent", t.cpu_utilization_percent.kind),
                ("gpu_utilization_percent", t.gpu_utilization_percent.kind),
                ("cpu_frequency_mhz", t.cpu_frequency_mhz.kind),
                ("thermal_state", t.thermal_state.kind),
                ("temperature_celsius", t.temperature_celsius.kind),
                ("battery_percent", t.battery_percent.kind),
                ("battery_state", t.battery_state.kind),
                ("power_source", t.power_source.kind),
                ("power_watts", t.power_watts.kind),
                ("memory_pressure_percent", t.memory_pressure_percent.kind),
            ];
            for (name, kind) in readings {
                match kind {
                    mesh_hardware::ReadingKind::Unavailable => {
                        report.unavailable_telemetry.insert(name.into());
                    }
                    mesh_hardware::ReadingKind::Estimated => {
                        report.estimated_telemetry.insert(name.into());
                    }
                    mesh_hardware::ReadingKind::Measured => {}
                }
            }
        } else {
            report.unavailable_telemetry.insert("all telemetry".into());
        }
        report.completed += 1;
        report.observed_execution_ms = report
            .observed_execution_ms
            .saturating_add(outcome.observed_execution_ms);
        if index < 4 {
            cold_n += 1;
            cold_ms = cold_ms.saturating_add(outcome.observed_execution_ms);
        }
        if index >= dataset.trials.len() / 2 {
            sustained_n += 1;
            sustained_ms = sustained_ms.saturating_add(outcome.observed_execution_ms);
        }
        report.degraded_decisions += u64::from(d.degraded);
        report.hysteresis_retained_decisions += u64::from(d.retained_by_hysteresis);
        if let Some(e) = &outcome.measured_energy {
            energy += e.joules;
            energy_uncertainty = energy_uncertainty
                .zip(e.uncertainty_joules)
                .map(|(a, b)| a + b);
            if !energy.is_finite() || energy_uncertainty.is_some_and(|v| !v.is_finite()) {
                return Err("measured energy/uncertainty sum exceeds finite range".into());
            }
            report.measured_energy_scope = Some(e.scope.clone());
            report.measured_energy_sources.insert(e.source.clone());
            report.measured_energy_tasks += 1;
        }
        if let Some(e) = d.estimated_energy {
            estimated += e.joules;
            estimates += 1;
        }
        if let Some(v) = outcome.responsiveness_probe_p95_ms {
            probe += v;
            probes += 1;
        }
        // Reveal only the selected observation, after its non-overlapping completion window.
        scheduler.observe(
            trial
                .available_at_unix_ms
                .saturating_add(outcome.observed_execution_ms),
            &d.worker_id,
            &trial.task_class,
            outcome.observed_execution_ms,
        );
    }
    if report.observed_execution_ms > 0 {
        report.throughput_tasks_per_second =
            1000.0 * report.completed as f64 / report.observed_execution_ms as f64;
    }
    if cold_ms > 0 {
        report.cold_start_throughput_tasks_per_second =
            Some(1000.0 * cold_n as f64 / cold_ms as f64);
    }
    if sustained_ms > 0 {
        report.sustained_throughput_tasks_per_second =
            Some(1000.0 * sustained_n as f64 / sustained_ms as f64);
    }
    if report.measured_energy_tasks == report.completed && report.completed > 0 {
        report.measured_total_joules = Some(energy);
        report.measured_total_uncertainty_joules = energy_uncertainty;
        report.measured_joules_per_task = Some(energy / report.completed as f64);
        report.measured_tasks_per_joule = Some(report.completed as f64 / energy);
    }
    if estimates == report.completed && report.completed > 0 {
        report.estimated_total_joules = Some(estimated);
    }
    if probes > 0 {
        report.responsiveness_probe_mean_p95_ms = Some(probe / probes as f64);
    }
    Ok(report)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn replay_has_no_fabricated_energy_and_is_reproducible() {
        let data = EnergyDataset::synthetic(60, 7);
        let a = evaluate_energy(&data).unwrap();
        assert_eq!(a, evaluate_energy(&data).unwrap());
        assert_eq!(a.len(), 5);
        assert!(a.iter().all(|r| r.measured_total_joules.is_none()));
        assert!(a.iter().all(|r| r.completed + r.paused == 60));
        assert!(a[1].estimated_total_joules < a[0].estimated_total_joules);
        assert!(a[1].degraded_decisions > 0);
    }
    #[test]
    fn physical_fixture_preserves_scope_uncertainty_and_missing_coverage() {
        // Numerical unit-test fixtures only; these are not hardware measurements.
        let mut data = EnergyDataset::synthetic(1, 0);
        data.simulated = false;
        data.provenance = "unit-test fixture, not a physical experiment".into();
        for a in &mut data.trials[0].alternatives {
            a.measured_energy = Some(MeasuredEnergy {
                joules: 2.0,
                source: "unit-test meter fixture".into(),
                scope: "unit-test-system-domain".into(),
                uncertainty_joules: Some(0.2),
            });
        }
        let reports = evaluate_energy(&data).unwrap();
        assert!(reports.iter().all(|r| r.measured_total_joules == Some(2.0)
            && r.measured_total_uncertainty_joules == Some(0.2)));
        data.trials[0].alternatives[1]
            .measured_energy
            .as_mut()
            .unwrap()
            .scope = "different-domain".into();
        assert!(evaluate_energy(&data).is_err());
        for a in &mut data.trials[0].alternatives {
            a.measured_energy = None;
        }
        assert!(
            evaluate_energy(&data)
                .unwrap()
                .iter()
                .all(|r| r.measured_total_joules.is_none()
                    && r.measured_total_uncertainty_joules.is_none())
        );
    }
    #[test]
    fn rejects_overlap_and_false_measurements() {
        let mut data = EnergyDataset::synthetic(2, 0);
        data.trials[1].available_at_unix_ms = data.trials[0].available_at_unix_ms;
        assert!(evaluate_energy(&data).is_err());
        let mut data = EnergyDataset::synthetic(2, 0);
        data.trials[0].alternatives[0].measured_energy = Some(MeasuredEnergy {
            joules: 1.0,
            source: "fake".into(),
            scope: "system".into(),
            uncertainty_joules: None,
        });
        assert!(evaluate_energy(&data).is_err());
    }
}
