//! Explainable energy/thermal decisions for already-compatible candidates.
//! This module never cancels or interrupts execution.
use mesh_hardware::{PowerSource, ReadingKind, Telemetry, ThermalLevel};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum OptimizationMode {
    #[default]
    CompletionTime,
    Energy,
    Balanced,
    BatteryPreservation,
    ThermalAvoidance,
}
impl OptimizationMode {
    pub const ALL: [Self; 5] = [
        Self::CompletionTime,
        Self::Energy,
        Self::Balanced,
        Self::BatteryPreservation,
        Self::ThermalAvoidance,
    ];
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum UnknownTelemetryPolicy {
    Allow,
    #[default]
    Pause,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ResourcePolicy {
    pub no_gpu_on_battery: bool,
    pub pause_at_thermal_state: Option<ThermalLevel>,
    pub pause_at_temperature_celsius: Option<f64>,
    pub temperature_hysteresis_celsius: f64,
    pub minimum_battery_percent: Option<f64>,
    pub battery_hysteresis_percent: f64,
    pub reserve_cpu_slots: u32,
    pub prefer_efficient_for_long_tasks_ms: Option<u64>,
    /// Exact telemetry sensor ID. Sensor domains must be comparable between workers.
    pub power_sensor: Option<String>,
    /// Explicit user power model; never reported as a measured wattage.
    pub estimated_active_watts: Option<f64>,
    /// Only used for enabled battery/thermal protections, not optional performance telemetry.
    pub unknown_telemetry: UnknownTelemetryPolicy,
}
impl Default for ResourcePolicy {
    fn default() -> Self {
        Self {
            no_gpu_on_battery: false,
            pause_at_thermal_state: None,
            pause_at_temperature_celsius: None,
            temperature_hysteresis_celsius: 5.0,
            minimum_battery_percent: None,
            battery_hysteresis_percent: 5.0,
            reserve_cpu_slots: 0,
            prefer_efficient_for_long_tasks_ms: None,
            power_sensor: None,
            estimated_active_watts: None,
            unknown_telemetry: UnknownTelemetryPolicy::Pause,
        }
    }
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct EnergyConfig {
    pub mode: OptimizationMode,
    pub resources: ResourcePolicy,
    /// Exact worker IDs override the default resource policy (whole-policy replacement).
    pub workers: BTreeMap<String, ResourcePolicy>,
    pub minimum_decision_interval_ms: u64,
    pub switch_improvement_percent: f64,
    pub maximum_telemetry_age_ms: u64,
    pub balanced_energy_weight: f64,
    pub target_batch_duration_ms: u64,
    pub maximum_batch_size: u32,
    pub maximum_history_keys: usize,
}
impl Default for EnergyConfig {
    fn default() -> Self {
        Self {
            mode: OptimizationMode::CompletionTime,
            resources: ResourcePolicy::default(),
            workers: BTreeMap::new(),
            minimum_decision_interval_ms: 10_000,
            switch_improvement_percent: 10.0,
            maximum_telemetry_age_ms: 15_000,
            balanced_energy_weight: 0.5,
            target_batch_duration_ms: 10_000,
            maximum_batch_size: 64,
            maximum_history_keys: 4096,
        }
    }
}
impl EnergyConfig {
    pub fn validate(&self) -> Result<(), String> {
        let valid_policy = |p: &ResourcePolicy| {
            p.pause_at_temperature_celsius
                .is_none_or(|v| v.is_finite() && (0.0..=200.0).contains(&v))
                && p.minimum_battery_percent
                    .is_none_or(|v| v.is_finite() && (0.0..=100.0).contains(&v))
                && p.estimated_active_watts
                    .is_none_or(|v| v.is_finite() && v > 0.0 && v <= 1_000_000.0)
                && p.temperature_hysteresis_celsius.is_finite()
                && (0.0..=100.0).contains(&p.temperature_hysteresis_celsius)
                && p.battery_hysteresis_percent.is_finite()
                && (0.0..=100.0).contains(&p.battery_hysteresis_percent)
                && p.power_sensor
                    .as_ref()
                    .is_none_or(|s| !s.is_empty() && s.len() <= 1024)
                && p.reserve_cpu_slots <= 4096
        };
        if !valid_policy(&self.resources)
            || self.workers.len() > 4096
            || self
                .workers
                .iter()
                .any(|(id, p)| id.is_empty() || !valid_policy(p))
            || !(1..=65_536).contains(&self.maximum_history_keys)
            || !(1..=4096).contains(&self.maximum_batch_size)
            || self.target_batch_duration_ms == 0
            || self.maximum_telemetry_age_ms == 0
            || self.minimum_decision_interval_ms == 0
            || !self.balanced_energy_weight.is_finite()
            || !(0.0..=1.0).contains(&self.balanced_energy_weight)
            || !self.switch_improvement_percent.is_finite()
            || !(0.0..=100.0).contains(&self.switch_improvement_percent)
        {
            return Err("invalid energy scheduling configuration".into());
        }
        Ok(())
    }
    pub fn policy(&self, id: &str) -> ResourcePolicy {
        let mut policy = self.workers.get(id).unwrap_or(&self.resources).clone();
        if self.mode == OptimizationMode::BatteryPreservation {
            policy.no_gpu_on_battery = true;
            policy.minimum_battery_percent = policy.minimum_battery_percent.or(Some(20.0));
        }
        if self.mode == OptimizationMode::ThermalAvoidance {
            policy.pause_at_thermal_state = policy
                .pause_at_thermal_state
                .or(Some(ThermalLevel::Serious));
            policy.pause_at_temperature_celsius =
                policy.pause_at_temperature_celsius.or(Some(85.0));
        }
        policy
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EnergyCandidate {
    pub worker_id: String,
    /// Caller must enforce OS, backend, memory, labels and device compatibility first.
    pub telemetry: Option<Telemetry>,
    pub cpu_capacity: u32,
    pub active_cpu_slots: u32,
    pub requested_cpu_slots: u32,
    pub gpu_workload: bool,
    pub active_tasks: u32,
    pub baseline_execution_ms: u64,
    pub transfer_ms: u64,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EnergyPrediction {
    pub joules: f64,
    pub watts: f64,
    pub source: String,
    /// Prediction is always an estimate even when its power input is measured.
    pub power_input_kind: ReadingKind,
    pub uncertainty_joules: Option<f64>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct EnergyDecision {
    pub worker_id: String,
    pub sustained_execution_ms: u64,
    pub completion_ms: u64,
    pub estimated_energy: Option<EnergyPrediction>,
    pub degraded: bool,
    pub recommended_batch_size: u32,
    pub retained_by_hysteresis: bool,
    pub explanation: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Admission {
    pub allowed: bool,
    pub reason: String,
}
#[derive(Clone, Debug, Default)]
struct Gate {
    thermal: bool,
    battery: bool,
    changed_at: u64,
}
#[derive(Clone, Debug)]
struct Sustained {
    count: u64,
    cold: f64,
    recent: f64,
    deviation: f64,
    updated_at: u64,
}
#[derive(Clone, Debug)]
struct Batch {
    size: u32,
    changed_at: u64,
}
#[derive(Clone, Debug)]
struct Choice {
    worker: String,
    changed_at: u64,
}
#[derive(Clone, Debug)]
pub struct EnergyScheduler {
    pub config: EnergyConfig,
    gates: BTreeMap<String, Gate>,
    history: BTreeMap<(String, String), Sustained>,
    choices: BTreeMap<String, Choice>,
    batches: BTreeMap<(String, String), Batch>,
}
impl EnergyScheduler {
    pub fn new(config: EnergyConfig) -> Result<Self, String> {
        config.validate()?;
        Ok(Self {
            config,
            gates: BTreeMap::new(),
            history: BTreeMap::new(),
            choices: BTreeMap::new(),
            batches: BTreeMap::new(),
        })
    }
    /// Re-registration may represent replacement hardware or a changed allocation.
    pub fn forget_worker(&mut self, id: &str) {
        self.history.retain(|(worker, _), _| worker != id);
        self.gates.remove(id);
        self.batches.retain(|(worker, _), _| worker != id);
        self.choices.retain(|_, choice| choice.worker != id);
    }
    /// Successful, comparable executions only: class must include shape, allocation,
    /// backend and hardware identity. No failed or partial execution timing.
    pub fn observe(&mut self, now_ms: u64, worker: &str, class: &str, execution_ms: u64) {
        if execution_ms == 0 {
            return;
        }
        let key = (worker.to_owned(), class.to_owned());
        if !self.history.contains_key(&key)
            && self.history.len() >= self.config.maximum_history_keys
        {
            if let Some(key) = self
                .history
                .iter()
                .min_by_key(|(key, s)| (s.updated_at, *key))
                .map(|(k, _)| k.clone())
            {
                self.history.remove(&key);
            }
        }
        let value = execution_ms as f64;
        let s = self.history.entry(key).or_insert(Sustained {
            count: 0,
            cold: value,
            recent: value,
            deviation: 0.0,
            updated_at: now_ms,
        });
        s.count = s.count.saturating_add(1);
        if s.count <= 4 {
            s.cold += (value - s.cold) / s.count as f64;
        }
        s.deviation = 0.75 * s.deviation + 0.25 * (value - s.recent).abs();
        s.recent = 0.75 * s.recent + 0.25 * value;
        s.updated_at = now_ms;
    }
    fn fresh<'a>(&self, now: u64, t: Option<&'a Telemetry>) -> Option<&'a Telemetry> {
        t.filter(|t| {
            t.validate().is_ok()
                && t.sampled_at_unix_ms <= now.saturating_add(5000)
                && now.saturating_sub(t.sampled_at_unix_ms) <= self.config.maximum_telemetry_age_ms
        })
    }
    pub fn admission(&mut self, now: u64, candidate: &EnergyCandidate) -> Admission {
        let p = self.config.policy(&candidate.worker_id);
        if candidate
            .active_cpu_slots
            .saturating_add(candidate.requested_cpu_slots)
            > candidate.cpu_capacity.saturating_sub(p.reserve_cpu_slots)
        {
            return Admission {
                allowed: false,
                reason: "CPU resources reserved for interactive use".into(),
            };
        }
        let t = self.fresh(now, candidate.telemetry.as_ref());
        let source = t.and_then(|t| t.power_source.value);
        let unknown = p.unknown_telemetry == UnknownTelemetryPolicy::Pause;
        if p.no_gpu_on_battery
            && candidate.gpu_workload
            && source != Some(PowerSource::Ac)
            && (source.is_some() || unknown)
        {
            return Admission {
                allowed: false,
                reason: "GPU requires AC power (battery/UPS or unknown source)".into(),
            };
        }
        let state = t.and_then(|t| t.thermal_state.value);
        let temp = t
            .and_then(|t| t.temperature_celsius.value.as_ref())
            .and_then(|v| v.iter().map(|v| v.value).reduce(f64::max));
        let charge = t.and_then(|t| t.battery_percent.value);
        let thermal_supported = p.pause_at_thermal_state.is_some() && state.is_some()
            || p.pause_at_temperature_celsius.is_some() && temp.is_some();
        let thermal_configured =
            p.pause_at_thermal_state.is_some() || p.pause_at_temperature_celsius.is_some();
        if !thermal_configured && p.minimum_battery_percent.is_none() {
            return Admission {
                allowed: true,
                reason: "resource policy permits new assignment".into(),
            };
        }
        // Either severity or temperature may enforce the threshold on each OS.
        let hot = p
            .pause_at_thermal_state
            .zip(state)
            .is_some_and(|(limit, v)| v >= limit)
            || p.pause_at_temperature_celsius
                .zip(temp)
                .is_some_and(|(limit, v)| v >= limit)
            || thermal_configured && !thermal_supported && unknown;
        let cool = (!thermal_configured || thermal_supported)
            && p.pause_at_thermal_state
                .zip(state)
                .is_none_or(|(limit, v)| v < limit)
            && p.pause_at_temperature_celsius
                .zip(temp)
                .is_none_or(|(limit, v)| v < limit - p.temperature_hysteresis_celsius);
        let low = p.minimum_battery_percent.is_some_and(|limit| match source {
            Some(PowerSource::Ac) => false,
            Some(PowerSource::Battery | PowerSource::Ups) => charge.map_or(unknown, |v| v <= limit),
            None => unknown,
        });
        let charged = source == Some(PowerSource::Ac)
            || p.minimum_battery_percent
                .zip(charge)
                .is_some_and(|(limit, v)| v > limit + p.battery_hysteresis_percent);
        if !self.gates.contains_key(&candidate.worker_id)
            && self.gates.len() >= self.config.maximum_history_keys
        {
            return Admission {
                allowed: false,
                reason: "resource-policy state capacity exhausted".into(),
            };
        }
        let gate = self.gates.entry(candidate.worker_id.clone()).or_default();
        if hot && !gate.thermal || low && !gate.battery {
            gate.changed_at = now;
        }
        gate.thermal |= hot;
        gate.battery |= low;
        if now.saturating_sub(gate.changed_at) >= self.config.minimum_decision_interval_ms {
            if cool && !hot {
                gate.thermal = false;
            }
            if charged && !low {
                gate.battery = false;
            }
        }
        Admission {
            allowed: !gate.thermal && !gate.battery,
            reason: if gate.thermal {
                "thermal pause (with hysteresis)"
            } else if gate.battery {
                "battery preservation pause (with hysteresis)"
            } else {
                "resource policy permits new assignment"
            }
            .into(),
        }
    }
    pub fn predict(&self, now: u64, class: &str, c: &EnergyCandidate) -> EnergyDecision {
        let p = self.config.policy(&c.worker_id);
        let s = self.history.get(&(c.worker_id.clone(), class.into()));
        let duration = s
            .map_or(c.baseline_execution_ms.max(1), |s| {
                (s.recent + s.deviation).ceil().min(u64::MAX as f64) as u64
            })
            .max(1);
        let degraded = s.is_some_and(|s| s.count >= 6 && s.recent > s.cold * 1.2);
        let t = self.fresh(now, c.telemetry.as_ref());
        let power = p
            .power_sensor
            .as_ref()
            .and_then(|id| {
                let r = &t?.power_watts;
                let watts = r.value.as_ref()?.iter().find(|v| &v.id == id)?.value;
                (watts > 0.0)
                    .then(|| (watts, r.kind, format!("{} ({id})", r.source), r.uncertainty))
            })
            .or_else(|| {
                p.estimated_active_watts.map(|w| {
                    (
                        w,
                        ReadingKind::Estimated,
                        "configured active-power model".into(),
                        None,
                    )
                })
            });
        let completion = duration.saturating_add(c.transfer_ms);
        let estimated_energy = power.map(|(watts, kind, source, _uncertainty)| EnergyPrediction {
            joules: watts * completion as f64 / 1000.0,
            watts,
            source,
            power_input_kind: kind,
            // Runtime, background load, attribution and instrument errors are not calibrated.
            uncertainty_joules: None,
        });
        let warm = t
            .and_then(|t| t.thermal_state.value)
            .is_some_and(|s| s >= ThermalLevel::Fair);
        let mut batch = (self.config.target_batch_duration_ms / duration)
            .max(1)
            .min(u64::from(self.config.maximum_batch_size)) as u32;
        if degraded || warm {
            batch = (batch / 2).max(1);
        }
        EnergyDecision {
            worker_id: c.worker_id.clone(),
            sustained_execution_ms: duration,
            completion_ms: completion,
            estimated_energy,
            degraded,
            recommended_batch_size: batch,
            retained_by_hysteresis: false,
            explanation: format!(
                "{:?}; {} sustained samples; {}; energy is predicted from an explicit power input; total uncertainty unquantified",
                self.config.mode,
                s.map_or(0, |s| s.count),
                if degraded {
                    "sustained degradation detected"
                } else {
                    "no sustained degradation detected"
                }
            ),
        }
    }
    pub fn select(
        &mut self,
        now: u64,
        class: &str,
        candidates: &[EnergyCandidate],
    ) -> Option<EnergyDecision> {
        let mut choices = Vec::new();
        for c in candidates {
            if self.admission(now, c).allowed {
                let mut d = self.predict(now, class, c);
                let key = (c.worker_id.clone(), class.to_owned());
                if !self.batches.contains_key(&key)
                    && self.batches.len() >= self.config.maximum_history_keys
                {
                    if let Some(key) = self
                        .batches
                        .iter()
                        .min_by_key(|(key, b)| (b.changed_at, *key))
                        .map(|(k, _)| k.clone())
                    {
                        self.batches.remove(&key);
                    }
                }
                let batch = self.batches.entry(key).or_insert(Batch {
                    size: d.recommended_batch_size,
                    changed_at: now,
                });
                let changed_enough =
                    batch.size.abs_diff(d.recommended_batch_size) >= batch.size.div_ceil(5);
                if changed_enough
                    && now.saturating_sub(batch.changed_at)
                        >= self.config.minimum_decision_interval_ms
                {
                    batch.size = d.recommended_batch_size;
                    batch.changed_at = now;
                }
                d.recommended_batch_size = batch.size;
                // A batch is a bounded group of independent assignments, never a kernel-size rewrite.
                if c.active_tasks < d.recommended_batch_size {
                    choices.push((c, d));
                }
            }
        }
        let fastest = choices.iter().map(|(_, d)| d.completion_ms).min()?.max(1) as f64;
        let least_energy = choices
            .iter()
            .filter_map(|(_, d)| d.estimated_energy.as_ref().map(|e| e.joules))
            .reduce(f64::min);
        let prefer_long = choices.iter().any(|(c, d)| {
            self.config
                .policy(&c.worker_id)
                .prefer_efficient_for_long_tasks_ms
                .is_some_and(|limit| d.sustained_execution_ms >= limit)
        });
        let score = |c: &EnergyCandidate, d: &EnergyDecision| {
            let time = d.completion_ms as f64 / fastest;
            let energy = match (least_energy, d.estimated_energy.as_ref()) {
                (Some(min), Some(e)) => e.joules / min.max(f64::MIN_POSITIVE),
                (Some(_), None) => f64::INFINITY,
                _ => time,
            };
            match self.config.mode {
                OptimizationMode::CompletionTime if !prefer_long => time,
                OptimizationMode::CompletionTime | OptimizationMode::Energy => energy,
                OptimizationMode::Balanced => {
                    let weight = self.config.balanced_energy_weight;
                    if weight == 0.0 {
                        time
                    } else if weight == 1.0 {
                        energy
                    } else {
                        (1.0 - weight) * time + weight * energy
                    }
                }
                OptimizationMode::BatteryPreservation => {
                    let source = self
                        .fresh(now, c.telemetry.as_ref())
                        .and_then(|t| t.power_source.value);
                    energy
                        * if source == Some(PowerSource::Ac) {
                            1.0
                        } else {
                            4.0
                        }
                }
                OptimizationMode::ThermalAvoidance => {
                    let t = self.fresh(now, c.telemetry.as_ref());
                    let severity = t
                        .and_then(|t| t.thermal_state.value)
                        .map_or(0.0, |v| v as u32 as f64);
                    let temp = t
                        .and_then(|t| t.temperature_celsius.value.as_ref())
                        .and_then(|v| v.iter().map(|v| v.value).reduce(f64::max))
                        .unwrap_or(0.0);
                    time * (1.0 + severity + ((temp - 50.0) / 35.0).max(0.0))
                }
            }
        };
        let best = choices.iter().min_by(|(a, ad), (b, bd)| {
            score(a, ad)
                .total_cmp(&score(b, bd))
                .then_with(|| a.worker_id.cmp(&b.worker_id))
        })?;
        let mut selected = best.1.clone();
        if let Some(previous) = self.choices.get(class) {
            if previous.worker != selected.worker_id {
                if let Some(old) = choices.iter().find(|(c, _)| c.worker_id == previous.worker) {
                    let old_score = score(old.0, &old.1);
                    let best_score = score(best.0, &best.1);
                    let improvement = if old_score.is_finite() && old_score > 0.0 {
                        100.0 * (old_score - best_score) / old_score
                    } else {
                        100.0
                    };
                    if now.saturating_sub(previous.changed_at)
                        < self.config.minimum_decision_interval_ms
                        || improvement < self.config.switch_improvement_percent
                    {
                        selected = old.1.clone();
                        selected.retained_by_hysteresis = true;
                    }
                }
            }
        }
        if !self.choices.contains_key(class)
            && self.choices.len() >= self.config.maximum_history_keys
        {
            self.choices.pop_first();
        }
        let previous = self.choices.entry(class.into()).or_insert(Choice {
            worker: selected.worker_id.clone(),
            changed_at: now,
        });
        if previous.worker != selected.worker_id {
            previous.worker = selected.worker_id.clone();
            previous.changed_at = now;
        }
        if selected.estimated_energy.is_none() {
            selected.explanation.push_str("; power/energy unavailable; completion-time fallback when all power inputs are missing");
        }
        Some(selected)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mesh_hardware::{DeviceValue, Reading};
    fn candidate(id: &str, ms: u64) -> EnergyCandidate {
        EnergyCandidate {
            worker_id: id.into(),
            telemetry: None,
            cpu_capacity: 8,
            active_cpu_slots: 0,
            requested_cpu_slots: 1,
            gpu_workload: false,
            active_tasks: 0,
            baseline_execution_ms: ms,
            transfer_ms: 0,
        }
    }
    fn telemetry(now: u64, source: PowerSource, state: ThermalLevel, temp: f64) -> Telemetry {
        Telemetry {
            sampled_at_unix_ms: now,
            power_source: Reading::measured(source, "test"),
            thermal_state: Reading::measured(state, "test"),
            temperature_celsius: Reading::measured(
                vec![DeviceValue {
                    id: "cpu".into(),
                    value: temp,
                }],
                "test",
            ),
            battery_percent: Reading::measured(50.0, "test"),
            ..Telemetry::default()
        }
    }
    fn scheduler(mode: OptimizationMode) -> EnergyScheduler {
        let mut config = EnergyConfig {
            mode,
            ..EnergyConfig::default()
        };
        config.workers.insert(
            "fast".into(),
            ResourcePolicy {
                estimated_active_watts: Some(100.0),
                ..ResourcePolicy::default()
            },
        );
        config.workers.insert(
            "efficient".into(),
            ResourcePolicy {
                estimated_active_watts: Some(10.0),
                ..ResourcePolicy::default()
            },
        );
        EnergyScheduler::new(config).unwrap()
    }
    #[test]
    fn objectives_compare_time_energy_and_balanced_scores() {
        let candidates = [candidate("fast", 100), candidate("efficient", 200)];
        assert_eq!(
            scheduler(OptimizationMode::CompletionTime)
                .select(0, "task", &candidates)
                .unwrap()
                .worker_id,
            "fast"
        );
        let d = scheduler(OptimizationMode::Energy)
            .select(0, "task", &candidates)
            .unwrap();
        assert_eq!(d.worker_id, "efficient");
        assert_eq!(d.estimated_energy.unwrap().joules, 2.0);
        assert_eq!(
            scheduler(OptimizationMode::Balanced)
                .select(0, "task", &candidates)
                .unwrap()
                .worker_id,
            "efficient"
        );
    }
    #[test]
    fn absent_power_never_becomes_zero_energy() {
        let mut s = EnergyScheduler::new(EnergyConfig {
            mode: OptimizationMode::Energy,
            ..EnergyConfig::default()
        })
        .unwrap();
        let d = s
            .select(0, "task", &[candidate("a", 100), candidate("b", 200)])
            .unwrap();
        assert_eq!(d.worker_id, "a");
        assert!(d.estimated_energy.is_none());
        assert!(d.explanation.contains("unavailable"));
    }
    #[test]
    fn unknown_power_ranks_after_known_power() {
        let mut s = scheduler(OptimizationMode::Energy);
        let d = s
            .select(
                0,
                "task",
                &[candidate("unknown", 1), candidate("efficient", 200)],
            )
            .unwrap();
        assert_eq!(d.worker_id, "efficient");
    }
    #[test]
    fn thermal_pause_resumes_only_after_cooldown_and_interval() {
        let mut s = EnergyScheduler::new(EnergyConfig {
            resources: ResourcePolicy {
                pause_at_temperature_celsius: Some(85.0),
                ..ResourcePolicy::default()
            },
            ..EnergyConfig::default()
        })
        .unwrap();
        let mut c = candidate("mac", 100);
        c.telemetry = Some(telemetry(
            1000,
            PowerSource::Ac,
            ThermalLevel::Nominal,
            86.0,
        ));
        assert!(!s.admission(1000, &c).allowed);
        c.telemetry = Some(telemetry(
            2000,
            PowerSource::Ac,
            ThermalLevel::Nominal,
            79.0,
        ));
        assert!(!s.admission(2000, &c).allowed);
        c.telemetry = Some(telemetry(
            12000,
            PowerSource::Ac,
            ThermalLevel::Nominal,
            82.0,
        ));
        assert!(!s.admission(12000, &c).allowed);
        c.telemetry = Some(telemetry(
            13000,
            PowerSource::Ac,
            ThermalLevel::Nominal,
            79.0,
        ));
        assert!(s.admission(13000, &c).allowed);
    }
    #[test]
    fn severity_and_linux_temperature_are_platform_alternatives() {
        let config = EnergyConfig {
            mode: OptimizationMode::ThermalAvoidance,
            ..EnergyConfig::default()
        };
        let mut s = EnergyScheduler::new(config).unwrap();
        let mut c = candidate("linux", 100);
        let mut t = telemetry(1000, PowerSource::Ac, ThermalLevel::Nominal, 60.0);
        t.thermal_state = Reading::unavailable("Linux");
        c.telemetry = Some(t);
        assert!(s.admission(1000, &c).allowed);
        c.telemetry.as_mut().unwrap().temperature_celsius = Reading::unavailable("missing");
        assert!(!s.admission(1000, &c).allowed);
    }
    #[test]
    fn battery_gpu_unknown_fallback_cpu_reservation_and_freshness() {
        let mut s = EnergyScheduler::new(EnergyConfig {
            resources: ResourcePolicy {
                no_gpu_on_battery: true,
                reserve_cpu_slots: 2,
                ..ResourcePolicy::default()
            },
            ..EnergyConfig::default()
        })
        .unwrap();
        let mut c = candidate("mac", 100);
        c.gpu_workload = true;
        assert!(!s.admission(1000, &c).allowed);
        c.telemetry = Some(telemetry(
            1000,
            PowerSource::Battery,
            ThermalLevel::Nominal,
            50.0,
        ));
        assert!(!s.admission(1000, &c).allowed);
        c.telemetry = Some(telemetry(
            1000,
            PowerSource::Ac,
            ThermalLevel::Nominal,
            50.0,
        ));
        assert!(s.admission(1000, &c).allowed);
        assert!(!s.admission(100_000, &c).allowed);
        c.gpu_workload = false;
        c.active_cpu_slots = 6;
        assert!(!s.admission(1000, &c).allowed);
        c.active_cpu_slots = 5;
        assert!(s.admission(1000, &c).allowed);
    }
    #[test]
    fn battery_pause_keeps_hysteresis_and_ac_restores_after_interval() {
        let mut s = scheduler(OptimizationMode::BatteryPreservation);
        let mut c = candidate("fast", 100);
        let mut t = telemetry(0, PowerSource::Battery, ThermalLevel::Nominal, 50.0);
        t.battery_percent.value = Some(15.0);
        c.telemetry = Some(t);
        assert!(!s.admission(0, &c).allowed);
        c.telemetry.as_mut().unwrap().battery_percent.value = Some(23.0);
        assert!(!s.admission(11000, &c).allowed);
        c.telemetry = Some(telemetry(
            12000,
            PowerSource::Ac,
            ThermalLevel::Nominal,
            50.0,
        ));
        assert!(s.admission(12000, &c).allowed);
    }
    #[test]
    fn placement_hysteresis_and_ineligible_worker_override() {
        let mut s = scheduler(OptimizationMode::CompletionTime);
        let mut candidates = [candidate("fast", 100), candidate("efficient", 200)];
        assert_eq!(s.select(0, "task", &candidates).unwrap().worker_id, "fast");
        candidates[1].baseline_execution_ms = 50;
        assert!(
            s.select(1000, "task", &candidates)
                .unwrap()
                .retained_by_hysteresis
        );
        assert_eq!(
            s.select(11000, "task", &candidates).unwrap().worker_id,
            "efficient"
        );
        candidates[1].cpu_capacity = 0;
        assert_eq!(
            s.select(12000, "task", &candidates).unwrap().worker_id,
            "fast"
        );
    }
    #[test]
    fn sustained_degradation_reduces_batch_and_changes_future_placement() {
        let mut s = scheduler(OptimizationMode::CompletionTime);
        for n in 0..8 {
            s.observe(n, "fast", "task", 100);
        }
        let c = candidate("fast", 10);
        let before = s.predict(10, "task", &c);
        for n in 8..24 {
            s.observe(n, "fast", "task", 500);
        }
        let after = s.predict(30, "task", &c);
        assert!(after.degraded);
        assert!(after.sustained_execution_ms > before.sustained_execution_ms);
        assert!(after.recommended_batch_size < before.recommended_batch_size);
        assert_eq!(
            s.select(100000, "task", &[c, candidate("efficient", 200)])
                .unwrap()
                .worker_id,
            "efficient"
        );
    }
    #[test]
    fn selected_power_domain_is_not_sum_of_overlapping_sensors() {
        let mut s = scheduler(OptimizationMode::Energy);
        s.config.workers.get_mut("fast").unwrap().power_sensor = Some("package".into());
        let mut c = candidate("fast", 1000);
        let mut t = telemetry(0, PowerSource::Ac, ThermalLevel::Nominal, 50.0);
        t.power_watts = Reading::measured(
            vec![
                DeviceValue {
                    id: "package".into(),
                    value: 20.0,
                },
                DeviceValue {
                    id: "core".into(),
                    value: 15.0,
                },
            ],
            "hwmon",
        );
        c.telemetry = Some(t);
        let energy = s.predict(0, "task", &c).estimated_energy.unwrap();
        assert_eq!(energy.joules, 20.0);
        assert_eq!(energy.power_input_kind, ReadingKind::Measured);
        assert!(energy.uncertainty_joules.is_none());
    }

    #[test]
    fn batch_changes_wait_for_minimum_interval_and_avoid_telemetry_flapping() {
        let mut s = scheduler(OptimizationMode::CompletionTime);
        let mut c = candidate("fast", 100);
        c.telemetry = Some(telemetry(0, PowerSource::Ac, ThermalLevel::Nominal, 50.0));
        let first = s.select(0, "task", &[c.clone()]).unwrap();
        assert_eq!(first.recommended_batch_size, 64);
        c.telemetry = Some(telemetry(1000, PowerSource::Ac, ThermalLevel::Fair, 60.0));
        assert_eq!(
            s.select(1000, "task", &[c.clone()])
                .unwrap()
                .recommended_batch_size,
            64
        );
        c.telemetry = Some(telemetry(11000, PowerSource::Ac, ThermalLevel::Fair, 60.0));
        assert_eq!(
            s.select(11000, "task", &[c.clone()])
                .unwrap()
                .recommended_batch_size,
            32
        );
        c.telemetry = Some(telemetry(
            12000,
            PowerSource::Ac,
            ThermalLevel::Nominal,
            50.0,
        ));
        assert_eq!(
            s.select(12000, "task", &[c])
                .unwrap()
                .recommended_batch_size,
            32
        );
    }
    #[test]
    fn unknown_source_does_not_release_a_battery_pause() {
        let mut s = scheduler(OptimizationMode::BatteryPreservation);
        let mut c = candidate("fast", 100);
        let mut t = telemetry(0, PowerSource::Battery, ThermalLevel::Nominal, 50.0);
        t.battery_percent.value = Some(10.0);
        c.telemetry = Some(t);
        assert!(!s.admission(0, &c).allowed);
        c.telemetry.as_mut().unwrap().sampled_at_unix_ms = 20000;
        c.telemetry.as_mut().unwrap().power_source = Reading::unavailable("source disappeared");
        c.telemetry.as_mut().unwrap().battery_percent.value = Some(90.0);
        assert!(!s.admission(20000, &c).allowed);
    }
    #[test]
    fn balanced_zero_energy_weight_handles_unknown_power_without_nan() {
        let mut s = scheduler(OptimizationMode::Balanced);
        s.config.balanced_energy_weight = 0.0;
        let d = s
            .select(
                0,
                "task",
                &[candidate("unknown", 1), candidate("fast", 100)],
            )
            .unwrap();
        assert_eq!(d.worker_id, "unknown");
    }
    #[test]
    fn bounded_history_and_invalid_configuration() {
        let mut s = scheduler(OptimizationMode::Energy);
        s.config.maximum_history_keys = 2;
        for n in 0..10 {
            s.observe(n, "fast", &n.to_string(), 100);
            s.select(n, &n.to_string(), &[candidate("fast", 100)]);
        }
        assert_eq!(s.history.len(), 2);
        assert_eq!(s.choices.len(), 2);
        let config = EnergyConfig {
            balanced_energy_weight: f64::NAN,
            ..EnergyConfig::default()
        };
        assert!(EnergyScheduler::new(config).is_err());
    }
}
