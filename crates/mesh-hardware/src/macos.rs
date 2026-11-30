use std::{
    ffi::{CStr, CString},
    mem::size_of,
    ptr,
};

use super::{CoreClass, Gpu, Platform, Power, Thermal};

#[derive(Default, serde::Deserialize)]
struct AppleInventory {
    gpus: Option<Vec<Gpu>>,
    power: Option<Power>,
    thermal: Option<Thermal>,
    available_memory_bytes: Option<u64>,
}

unsafe extern "C" {
    fn mesh_apple_inventory() -> *mut libc::c_char;
}

pub(super) fn discover() -> Platform {
    // SAFETY: the shim returns an owned, malloc-allocated NUL-terminated buffer or null.
    let pointer = unsafe { mesh_apple_inventory() };
    let inventory: AppleInventory = if pointer.is_null() {
        AppleInventory::default()
    } else {
        // SAFETY: pointer is live through decoding and is released exactly once.
        let inventory = serde_json::from_slice(unsafe { CStr::from_ptr(pointer) }.to_bytes())
            .unwrap_or_default();
        unsafe { libc::free(pointer.cast()) };
        inventory
    };
    let total = total_memory();
    let available = inventory
        .available_memory_bytes
        .map(|bytes| bytes.min(total.unwrap_or(u64::MAX)));
    let unified_memory = inventory.gpus.as_ref().and_then(|gpus| {
        (!gpus.is_empty() && gpus.iter().all(|gpu| gpu.unified_memory.is_some()))
            .then(|| gpus.iter().all(|gpu| gpu.unified_memory == Some(true)))
    });
    let topology: Vec<_> = (0..sys_u32("hw.nperflevels").unwrap_or(0).min(32))
        .filter_map(|level| {
            let key = format!("hw.perflevel{level}");
            Some(CoreClass {
                class: sys_string(&format!("{key}.name"))?,
                physical_cores: sys_u32(&format!("{key}.physicalcpu")),
                logical_cores: sys_u32(&format!("{key}.logicalcpu")),
            })
        })
        .collect();
    let mut extensions = Vec::new();
    #[cfg(target_arch = "aarch64")]
    {
        macro_rules! detect {
            ($($feature:tt),+) => {
                $(if std::arch::is_aarch64_feature_detected!($feature) { extensions.push($feature.into()); })+
            }
        }
        detect!(
            "neon", "aes", "sha2", "sha3", "crc", "lse", "dotprod", "fp16", "i8mm", "bf16"
        );
    }
    Platform {
        cpu_model: sys_string("machdep.cpu.brand_string"),
        physical_cores: sys_u32("hw.physicalcpu"),
        logical_cores: sys_u32("hw.logicalcpu"),
        instruction_sets: (!extensions.is_empty()).then_some(extensions),
        core_topology: (!topology.is_empty()).then_some(topology),
        system_memory_bytes: total,
        available_memory_bytes: available,
        memory_limit_bytes: total,
        gpus: inventory.gpus,
        unified_memory,
        power: inventory.power,
        thermal: inventory.thermal,
    }
}

fn sys_u32(name: &str) -> Option<u32> {
    let bytes = sysctl(name, size_of::<u32>())?;
    Some(u32::from_ne_bytes(bytes.try_into().ok()?))
}

fn sys_string(name: &str) -> Option<String> {
    let bytes = sysctl(name, 256)?;
    let value = CStr::from_bytes_until_nul(&bytes).ok()?.to_str().ok()?;
    (!value.is_empty()).then(|| value.to_owned())
}

fn sysctl(name: &str, capacity: usize) -> Option<Vec<u8>> {
    let key = CString::new(name).ok()?;
    let mut bytes = vec![0; capacity];
    let mut size = capacity;
    // SAFETY: key is NUL-terminated and bytes provides size writable bytes.
    let result = unsafe {
        libc::sysctlbyname(
            key.as_ptr(),
            bytes.as_mut_ptr().cast(),
            &mut size,
            ptr::null_mut(),
            0,
        )
    };
    if result != 0 || size > capacity {
        return None;
    }
    bytes.truncate(size);
    Some(bytes)
}

fn total_memory() -> Option<u64> {
    let mut mib = [libc::CTL_HW, libc::HW_MEMSIZE];
    let mut bytes = 0u64;
    let mut size = size_of::<u64>();
    // SAFETY: the MIB and output buffer are valid and this is a read-only query.
    let result = unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            mib.len() as libc::c_uint,
            (&mut bytes as *mut u64).cast(),
            &mut size,
            ptr::null_mut(),
            0,
        )
    };
    (result == 0 && size == size_of::<u64>() && bytes > 0).then_some(bytes)
}

pub(super) fn telemetry() -> (crate::Telemetry, Option<(u64, u64)>) {
    use crate::{PowerSource, Reading, ThermalLevel};
    #[derive(Default, serde::Deserialize)]
    struct Sample {
        cpu: Option<(u64, u64)>,
        memory_occupancy: Option<f64>,
        thermal: Option<u32>,
        source: Option<PowerSource>,
        battery_percent: Option<f64>,
        battery_state: Option<String>,
    }
    unsafe extern "C" {
        fn mesh_apple_telemetry() -> *mut libc::c_char;
    }
    // SAFETY: owned malloc buffer from the Objective-C shim, freed once after decode.
    let pointer = unsafe { mesh_apple_telemetry() };
    let sample: Sample = if pointer.is_null() {
        Sample::default()
    } else {
        let sample = serde_json::from_slice(unsafe { CStr::from_ptr(pointer) }.to_bytes())
            .unwrap_or_default();
        unsafe { libc::free(pointer.cast()) };
        sample
    };
    let thermal_state = match sample.thermal {
        Some(n @ 0..=3) => Reading::measured(
            [
                ThermalLevel::Nominal,
                ThermalLevel::Fair,
                ThermalLevel::Serious,
                ThermalLevel::Critical,
            ][n as usize],
            "NSProcessInfo.thermalState",
        ),
        _ => Reading::unavailable("NSProcessInfo thermal state unavailable"),
    };
    let mut t = crate::Telemetry {
        thermal_state,
        ..crate::Telemetry::default()
    };
    if let Some(v) = sample.memory_occupancy {
        t.memory_pressure_percent = Reading::estimated(
            v,
            "Mach HOST_VM_INFO64",
            "memory occupancy proxy; not OS memory-pressure severity or Linux PSI",
        );
    }
    if let Some(v) = sample.source {
        t.power_source = Reading::measured(v, "IOPSGetProvidingPowerSourceType");
    }
    if let Some(v) = sample.battery_percent {
        t.battery_percent = Reading::measured(v, "IOPowerSources current/max capacity");
    }
    if let Some(v) = sample.battery_state {
        t.battery_state = Reading::measured(v, "IOPowerSources power source state");
    }
    t.gpu_utilization_percent = Reading::unavailable(
        "no supported unprivileged system GPU utilization interface enabled on macOS",
    );
    t.cpu_frequency_mhz = Reading::unavailable(
        "no supported unprivileged live Apple Silicon frequency interface enabled",
    );
    t.power_watts = Reading::unavailable(
        "no supported unprivileged system wattmeter enabled; use external instrumentation for energy research",
    );
    t.temperature_celsius = Reading::unavailable(
        "public Foundation thermal severity used; no private SMC temperature keys",
    );
    (t, sample.cpu)
}
