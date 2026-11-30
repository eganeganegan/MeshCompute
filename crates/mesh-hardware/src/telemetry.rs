//! Unprivileged, best-effort runtime telemetry. Missing data is never a real zero.
use serde::{Deserialize, Serialize};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReadingKind {
    Measured,
    Estimated,
    Unavailable,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Reading<T> {
    pub value: Option<T>,
    pub kind: ReadingKind,
    pub source: String,
    /// Absolute uncertainty in the reading's units; None means unquantified.
    pub uncertainty: Option<f64>,
    pub note: String,
}
impl<T> Reading<T> {
    pub fn unavailable(reason: &str) -> Self {
        Self {
            value: None,
            kind: ReadingKind::Unavailable,
            source: String::new(),
            uncertainty: None,
            note: reason.into(),
        }
    }
    pub fn measured(value: T, source: &str) -> Self {
        Self {
            value: Some(value),
            kind: ReadingKind::Measured,
            source: source.into(),
            uncertainty: None,
            note: "OS/driver reported; instrument accuracy unquantified".into(),
        }
    }
    pub fn estimated(value: T, source: &str, note: &str) -> Self {
        Self {
            value: Some(value),
            kind: ReadingKind::Estimated,
            source: source.into(),
            uncertainty: None,
            note: note.into(),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DeviceValue {
    /// Sensor/domain ID, not necessarily a whole-system measurement. Never sum overlapping domains.
    pub id: String,
    pub value: f64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ThermalLevel {
    Nominal,
    Fair,
    Serious,
    Critical,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PowerSource {
    Ac,
    Battery,
    Ups,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Telemetry {
    pub schema_version: u32,
    pub sampled_at_unix_ms: u64,
    /// CPU counter interval. Instantaneous driver values can have different averaging windows.
    pub interval_ms: u64,
    pub cpu_utilization_percent: Reading<f64>,
    pub gpu_utilization_percent: Reading<Vec<DeviceValue>>,
    pub cpu_frequency_mhz: Reading<Vec<DeviceValue>>,
    pub thermal_state: Reading<ThermalLevel>,
    pub temperature_celsius: Reading<Vec<DeviceValue>>,
    pub battery_percent: Reading<f64>,
    pub battery_state: Reading<String>,
    pub power_source: Reading<PowerSource>,
    pub power_watts: Reading<Vec<DeviceValue>>,
    /// Linux PSI some/avg10 stall percentage; macOS memory occupancy is explicitly estimated.
    pub memory_pressure_percent: Reading<f64>,
}
impl Default for Telemetry {
    fn default() -> Self {
        let reason = "unsupported interface, missing device, or insufficient read permission";
        Self {
            schema_version: 1,
            sampled_at_unix_ms: 0,
            interval_ms: 0,
            cpu_utilization_percent: Reading::unavailable("requires two valid CPU counter samples"),
            gpu_utilization_percent: Reading::unavailable(reason),
            cpu_frequency_mhz: Reading::unavailable(reason),
            thermal_state: Reading::unavailable(reason),
            temperature_celsius: Reading::unavailable(reason),
            battery_percent: Reading::unavailable(reason),
            battery_state: Reading::unavailable(reason),
            power_source: Reading::unavailable(reason),
            power_watts: Reading::unavailable(reason),
            memory_pressure_percent: Reading::unavailable(reason),
        }
    }
}
impl Telemetry {
    pub fn validate(&self) -> Result<(), String> {
        fn reading<T>(r: &Reading<T>) -> bool {
            (r.kind == ReadingKind::Unavailable) == r.value.is_none()
                && r.uncertainty.is_none_or(|v| v.is_finite() && v >= 0.0)
                && (r.kind == ReadingKind::Unavailable || !r.source.is_empty())
                && r.source.len() <= 1024
                && r.note.len() <= 1024
        }
        fn percent(r: &Reading<f64>) -> bool {
            reading(r)
                && r.value
                    .is_none_or(|v| v.is_finite() && (0.0..=100.0).contains(&v))
        }
        fn devices(r: &Reading<Vec<DeviceValue>>, min: f64, max: f64) -> bool {
            reading(r)
                && r.value.as_ref().is_none_or(|v| {
                    v.len() <= 256
                        && v.iter().all(|d| {
                            !d.id.is_empty()
                                && d.id.len() <= 1024
                                && d.value.is_finite()
                                && (min..=max).contains(&d.value)
                        })
                })
        }
        if self.schema_version != 1
            || !percent(&self.cpu_utilization_percent)
            || !percent(&self.battery_percent)
            || !percent(&self.memory_pressure_percent)
            || !devices(&self.gpu_utilization_percent, 0.0, 100.0)
            || !devices(&self.cpu_frequency_mhz, 0.0, 1_000_000.0)
            || !devices(&self.temperature_celsius, -273.15, 1000.0)
            || !devices(&self.power_watts, 0.0, 1_000_000.0)
            || !reading(&self.thermal_state)
            || !reading(&self.power_source)
            || !reading(&self.battery_state)
            || self
                .battery_state
                .value
                .as_ref()
                .is_some_and(|v| v.len() > 128)
        {
            return Err("unsupported or invalid telemetry record".into());
        }
        Ok(())
    }
}

#[derive(Default)]
pub struct TelemetrySampler {
    previous_cpu: Option<(u64, u64)>,
    previous_at: Option<Instant>,
}
impl TelemetrySampler {
    /// Blocking OS reads: call from a blocking pool in async runtimes.
    pub fn sample(&mut self) -> Telemetry {
        let now = Instant::now();
        #[cfg(target_os = "linux")]
        let (mut report, cpu) = super::telemetry_linux::sample(std::path::Path::new("/"));
        #[cfg(target_os = "macos")]
        let (mut report, cpu) = super::macos::telemetry();
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let (mut report, cpu) = (Telemetry::default(), None);
        report.interval_ms = self.previous_at.map_or(0, |previous| {
            now.duration_since(previous)
                .as_millis()
                .min(u128::from(u64::MAX)) as u64
        });
        report.sampled_at_unix_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .min(u128::from(u64::MAX)) as u64;
        if let (Some(previous), Some(current)) = (self.previous_cpu, cpu) {
            if let Some(percent) = cpu_percent(previous, current) {
                report.cpu_utilization_percent = Reading::measured(
                    percent,
                    "OS CPU time counter delta (idle includes iowait on Linux)",
                );
            }
        }
        self.previous_cpu = cpu;
        self.previous_at = Some(now);
        report
    }
}
fn cpu_percent(previous: (u64, u64), current: (u64, u64)) -> Option<f64> {
    let total = current.0.checked_sub(previous.0)?;
    let idle = current.1.checked_sub(previous.1)?;
    (total > 0 && idle <= total).then(|| 100.0 * (total - idle) as f64 / total as f64)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn deltas_reject_reset_and_zero_intervals() {
        assert_eq!(cpu_percent((100, 50), (200, 75)), Some(75.0));
        assert_eq!(cpu_percent((100, 50), (100, 50)), None);
        assert_eq!(cpu_percent((100, 50), (90, 60)), None);
        assert_eq!(cpu_percent((100, 50), (110, 70)), None);
    }
    #[test]
    fn unavailable_is_not_zero_and_invalid_samples_are_rejected() {
        let mut t = Telemetry::default();
        assert!(t.validate().is_ok());
        t.battery_percent = Reading::measured(101.0, "test");
        assert!(t.validate().is_err());
        t.battery_percent = Reading::measured(f64::NAN, "test");
        assert!(t.validate().is_err());
    }
}
