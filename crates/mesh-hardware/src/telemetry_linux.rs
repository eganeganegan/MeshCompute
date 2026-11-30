use crate::{DeviceValue, PowerSource, Reading, Telemetry};
use std::{
    fs,
    path::{Path, PathBuf},
};
fn text(p: impl AsRef<Path>) -> Option<String> {
    Some(fs::read_to_string(p).ok()?.trim().into())
}
fn number(p: impl AsRef<Path>) -> Option<f64> {
    text(p)?.parse::<f64>().ok().filter(|v| v.is_finite())
}
fn entries(p: impl AsRef<Path>) -> Vec<PathBuf> {
    let mut paths: Vec<_> = fs::read_dir(p)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| e.path())
        .collect();
    paths.sort();
    paths
}
fn add(values: &mut Vec<DeviceValue>, path: &Path, scale: f64, low: f64, high: f64) {
    if values.len() >= 256 {
        return;
    }
    if let Some(value) = number(path)
        .map(|v| v * scale)
        .filter(|v| (low..=high).contains(v))
    {
        values.push(DeviceValue {
            id: path.to_string_lossy().into_owned(),
            value,
        });
    }
}
fn values(values: Vec<DeviceValue>, source: &str) -> Reading<Vec<DeviceValue>> {
    if values.is_empty() {
        Reading::unavailable(&format!("{source}: no readable supported sensors"))
    } else {
        Reading::measured(values, source)
    }
}
pub(super) fn sample(root: &Path) -> (Telemetry, Option<(u64, u64)>) {
    let mut report = Telemetry::default();
    let cpu = text(root.join("proc/stat")).and_then(|s| cpu_counters(&s));
    let mut frequency = Vec::new();
    let mut estimated = false;
    for policy in entries(root.join("sys/devices/system/cpu/cpufreq")) {
        let before = frequency.len();
        add(
            &mut frequency,
            &policy.join("cpuinfo_cur_freq"),
            0.001,
            1.0,
            1_000_000.0,
        );
        if before == frequency.len() {
            add(
                &mut frequency,
                &policy.join("scaling_cur_freq"),
                0.001,
                1.0,
                1_000_000.0,
            );
            estimated |= before < frequency.len();
        }
    }
    report.cpu_frequency_mhz = values(frequency, "Linux CPUFreq sysfs kHz / 1000");
    if estimated && report.cpu_frequency_mhz.value.is_some() {
        report.cpu_frequency_mhz.kind = crate::ReadingKind::Estimated;
        report.cpu_frequency_mhz.note = "includes scaling_cur_freq: driver requested/approximated frequency, not guaranteed actual clock".into();
    }
    let mut gpu = Vec::new();
    for card in entries(root.join("sys/class/drm")) {
        let name = card.file_name().and_then(|s| s.to_str()).unwrap_or("");
        if name
            .strip_prefix("card")
            .is_some_and(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
        {
            add(
                &mut gpu,
                &card.join("device/gpu_busy_percent"),
                1.0,
                0.0,
                100.0,
            );
        }
    }
    report.gpu_utilization_percent = values(
        gpu,
        "Linux DRM gpu_busy_percent; only listed devices covered",
    );
    let mut temperatures = Vec::new();
    let mut power = Vec::new();
    for monitor in entries(root.join("sys/class/hwmon")) {
        for file in entries(&monitor) {
            let name = file.file_name().and_then(|s| s.to_str()).unwrap_or("");
            if name.starts_with("temp") && name.ends_with("_input") {
                add(&mut temperatures, &file, 0.001, -273.15, 1000.0);
            }
            if name.starts_with("power") && (name.ends_with("_average") || name.ends_with("_input"))
            {
                // Prefer average when both exist for the same domain.
                if name.ends_with("_input")
                    && monitor.join(name.replace("_input", "_average")).exists()
                {
                    continue;
                }
                add(&mut power, &file, 0.000001, 0.0, 1_000_000.0);
            }
        }
    }
    if temperatures.is_empty() {
        for zone in entries(root.join("sys/class/thermal")) {
            add(
                &mut temperatures,
                &zone.join("temp"),
                0.001,
                -273.15,
                1000.0,
            );
        }
    }
    report.temperature_celsius = values(temperatures, "Linux hwmon/thermal millidegrees C / 1000");
    report.thermal_state = Reading::unavailable(
        "Linux has no portable system thermal severity; use explicit temperature thresholds",
    );
    let mut ac = false;
    let mut discharging = false;
    for supply in entries(root.join("sys/class/power_supply")) {
        match text(supply.join("type")).as_deref() {
            Some("Battery") => {
                // Multiple batteries: use lowest reported charge, without assuming equal capacities.
                if let Some(v) =
                    number(supply.join("capacity")).filter(|v| (0.0..=100.0).contains(v))
                {
                    if report
                        .battery_percent
                        .value
                        .is_none_or(|previous| v < previous)
                    {
                        report.battery_percent =
                            Reading::measured(v, &supply.join("capacity").to_string_lossy());
                    }
                }
                if let Some(state) = text(supply.join("status")) {
                    discharging |= state == "Discharging";
                    ac |= state == "Charging";
                    report.battery_state =
                        Reading::measured(state, "Linux power_supply/status (last listed battery)");
                }
                add(
                    &mut power,
                    &supply.join("power_now"),
                    0.000001,
                    0.0,
                    1_000_000.0,
                );
            }
            Some("Mains" | "USB" | "USB_C" | "USB_PD") => {
                ac |= number(supply.join("online")) == Some(1.0);
            }
            _ => {}
        }
    }
    report.power_source = if ac && discharging {
        Reading::estimated(
            PowerSource::Battery,
            "Linux power_supply/status and online",
            "conflicting or hybrid supplies; discharging battery conservatively treated as battery",
        )
    } else if ac {
        Reading::measured(PowerSource::Ac, "Linux power_supply")
    } else if discharging {
        Reading::measured(PowerSource::Battery, "Linux power_supply")
    } else {
        Reading::unavailable("no online supply or discharging battery; source cannot be inferred")
    };
    report.power_watts = values(
        power,
        "Linux hwmon/power_supply microwatts / 1000000; separate domains, not whole-system totals",
    );
    if let Some(pressure) = text(root.join("proc/pressure/memory")).and_then(|s| psi(&s)) {
        report.memory_pressure_percent = Reading::measured(
            pressure,
            "/proc/pressure/memory some avg10; stalled wall time % over 10 seconds",
        );
    }
    (report, cpu)
}
fn cpu_counters(s: &str) -> Option<(u64, u64)> {
    let fields: Vec<u64> = s
        .lines()
        .find(|s| s.starts_with("cpu "))?
        .split_whitespace()
        .skip(1)
        .take(8)
        .map(str::parse)
        .collect::<Result<_, _>>()
        .ok()?;
    if fields.len() < 4 {
        return None;
    }
    let total = fields.iter().try_fold(0u64, |a, v| a.checked_add(*v))?;
    Some((total, fields[3].checked_add(*fields.get(4).unwrap_or(&0))?))
}
fn psi(s: &str) -> Option<f64> {
    let v = s
        .lines()
        .find(|s| s.starts_with("some "))?
        .split_whitespace()
        .find_map(|s| s.strip_prefix("avg10="))?
        .parse::<f64>()
        .ok()?;
    (v.is_finite() && (0.0..=100.0).contains(&v)).then_some(v)
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn proc_parsing_excludes_guest_and_rejects_invalid_pressure() {
        assert_eq!(
            cpu_counters("cpu  10 20 30 40 5 6 7 8 100 100\ncpu0 1 2"),
            Some((126, 45))
        );
        assert_eq!(cpu_counters("cpu broken"), None);
        assert_eq!(psi("some avg10=2.50 avg60=1.0 total=20"), Some(2.5));
        assert_eq!(psi("some avg10=NaN"), None);
        assert_eq!(psi("some avg10=101"), None);
    }
    #[test]
    fn missing_interfaces_are_unavailable_not_idle_or_ac() {
        let (t, cpu) = sample(Path::new("/this-path-must-not-exist-mesh-telemetry"));
        assert!(t.validate().is_ok());
        assert!(cpu.is_none());
        assert!(t.power_watts.value.is_none());
        assert!(t.power_source.value.is_none());
    }
    #[test]
    fn sysfs_units_fallback_and_domains() {
        let root = std::env::temp_dir().join(format!(
            "mesh-telemetry-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let write = |path: &str, value: &str| {
            let p = root.join(path);
            fs::create_dir_all(p.parent().unwrap()).unwrap();
            fs::write(p, value).unwrap();
        };
        write(
            "sys/devices/system/cpu/cpufreq/policy0/scaling_cur_freq",
            "2400000",
        );
        write("sys/class/hwmon/hwmon0/temp1_input", "82500");
        write("sys/class/hwmon/hwmon0/power1_average", "12000000");
        write("sys/class/hwmon/hwmon0/power1_input", "13000000");
        write("sys/class/power_supply/BAT0/type", "Battery");
        write("sys/class/power_supply/BAT0/status", "Discharging");
        write("sys/class/power_supply/BAT0/capacity", "30");
        write("sys/class/drm/card0/device/gpu_busy_percent", "56");
        let (t, _) = sample(&root);
        assert!(t.validate().is_ok());
        assert_eq!(t.cpu_frequency_mhz.kind, crate::ReadingKind::Estimated);
        assert_eq!(t.cpu_frequency_mhz.value.unwrap()[0].value, 2400.0);
        assert_eq!(t.temperature_celsius.value.unwrap()[0].value, 82.5);
        let power = t.power_watts.value.unwrap();
        assert_eq!(power.len(), 1);
        assert_eq!(power[0].value, 12.0);
        assert_eq!(t.power_source.value, Some(PowerSource::Battery));
        assert_eq!(t.battery_percent.value, Some(30.0));
        write("sys/class/power_supply/AC/type", "Mains");
        write("sys/class/power_supply/AC/online", "1");
        let (hybrid, _) = sample(&root);
        assert_eq!(hybrid.power_source.value, Some(PowerSource::Battery));
        assert_eq!(hybrid.power_source.kind, crate::ReadingKind::Estimated);
        fs::remove_dir_all(root).unwrap();
    }
}
