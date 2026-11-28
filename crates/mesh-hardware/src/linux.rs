use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::{CStr, c_char, c_int, c_void},
    fs,
    path::Path,
};

use super::{CoreClass, Gpu, Platform, Power, Temperature, Thermal};

pub(super) fn discover() -> Platform {
    let cpuinfo = fs::read_to_string("/proc/cpuinfo").unwrap_or_default();
    let cpu_root = Path::new("/sys/devices/system/cpu");
    let ids = read(cpu_root.join("online")).and_then(|value| cpu_list(&value));
    let (physical, topology) = ids
        .as_ref()
        .map(|ids| cores(cpu_root, ids))
        .unwrap_or_default();
    let meminfo = fs::read_to_string("/proc/meminfo").unwrap_or_default();
    let total = meminfo_bytes(&meminfo, "MemTotal").filter(|total| *total > 0);
    let available = meminfo_bytes(&meminfo, "MemAvailable");
    let (limit, remaining) = memory_cgroup();
    let gpus = gpus();
    let unified_memory = gpus.as_ref().and_then(|gpus| {
        (!gpus.is_empty() && gpus.iter().all(|gpu| gpu.unified_memory.is_some()))
            .then(|| gpus.iter().all(|gpu| gpu.unified_memory == Some(true)))
    });
    Platform {
        cpu_model: cpu_model(&cpuinfo),
        physical_cores: physical.or_else(|| proc_physical_cores(&cpuinfo)),
        logical_cores: ids
            .as_ref()
            .and_then(|ids| u32::try_from(ids.len()).ok())
            .or_else(|| {
                u32::try_from(values(&cpuinfo, "processor").count())
                    .ok()
                    .filter(|n| *n > 0)
            }),
        instruction_sets: instruction_sets(&cpuinfo),
        core_topology: topology,
        system_memory_bytes: total,
        available_memory_bytes: smaller(available, remaining),
        memory_limit_bytes: smaller(total, limit),
        gpus,
        unified_memory,
        power: power(),
        thermal: thermal(),
    }
}

fn read(path: impl AsRef<Path>) -> Option<String> {
    let value = fs::read_to_string(path).ok()?;
    Some(value.trim().to_owned())
}

fn entries(path: impl AsRef<Path>) -> Option<impl Iterator<Item = fs::DirEntry>> {
    Some(fs::read_dir(path).ok()?.flatten())
}

fn number(path: impl AsRef<Path>) -> Option<u64> {
    read(path)?.parse().ok()
}

fn values<'a>(contents: &'a str, key: &'a str) -> impl Iterator<Item = &'a str> {
    contents.lines().filter_map(move |line| {
        let (name, value) = line.split_once(':')?;
        (name.trim() == key).then(|| value.trim())
    })
}

fn cpu_model(cpuinfo: &str) -> Option<String> {
    let models: BTreeSet<_> = values(cpuinfo, "model name")
        .filter(|name| !name.is_empty())
        .collect();
    if !models.is_empty() {
        return Some(models.into_iter().collect::<Vec<_>>().join(" / "));
    }
    let parts: BTreeSet<_> = cpuinfo
        .split("\n\n")
        .filter_map(|record| {
            let implementer = values(record, "CPU implementer").next()?;
            let part = values(record, "CPU part").next()?;
            Some(format!("ARM implementer {implementer}, part {part}"))
        })
        .collect();
    (!parts.is_empty()).then(|| parts.into_iter().collect::<Vec<_>>().join(" / "))
}

fn proc_physical_cores(cpuinfo: &str) -> Option<u32> {
    let mut cores = BTreeSet::new();
    for record in cpuinfo
        .split("\n\n")
        .filter(|record| !record.trim().is_empty())
    {
        if values(record, "processor").next().is_some() {
            cores.insert((
                values(record, "physical id").next()?,
                values(record, "core id").next()?,
            ));
        }
    }
    u32::try_from(cores.len()).ok().filter(|count| *count > 0)
}

fn instruction_sets(cpuinfo: &str) -> Option<Vec<String>> {
    let mut flags = values(cpuinfo, "flags").chain(values(cpuinfo, "Features"));
    let mut common: BTreeSet<_> = flags.next()?.split_whitespace().collect();
    for reported in flags {
        let reported: BTreeSet<_> = reported.split_whitespace().collect();
        common.retain(|flag| reported.contains(flag));
    }
    Some(common.into_iter().map(str::to_owned).collect())
}

fn cpu_list(value: &str) -> Option<BTreeSet<u32>> {
    let mut ids = BTreeSet::new();
    for range in value.split(',') {
        let (first, last) = range.split_once('-').unwrap_or((range, range));
        let first: u32 = first.parse().ok()?;
        let last: u32 = last.parse().ok()?;
        if first > last || last > 1_048_575 {
            return None;
        }
        ids.extend(first..=last);
    }
    Some(ids)
}

fn cores(root: &Path, ids: &BTreeSet<u32>) -> (Option<u32>, Option<Vec<CoreClass>>) {
    let mut groups: BTreeMap<u64, (u32, BTreeSet<String>)> = BTreeMap::new();
    let mut physical = BTreeSet::new();
    let mut unknown_siblings = false;
    let mut unknown_capacity = false;
    for id in ids {
        let cpu = root.join(format!("cpu{id}"));
        let siblings = read(cpu.join("topology/core_cpus_list"))
            .or_else(|| read(cpu.join("topology/thread_siblings_list")));
        if let Some(siblings) = &siblings {
            physical.insert(siblings.clone());
        } else {
            unknown_siblings = true;
        }
        if let Some(capacity) = number(cpu.join("cpu_capacity")) {
            let (logical, cores) = groups.entry(capacity).or_default();
            *logical += 1;
            if let Some(siblings) = siblings {
                cores.insert(siblings);
            }
        } else {
            unknown_capacity = true;
        }
    }
    let physical_count = (!unknown_siblings).then_some(physical.len() as u32);
    let topology = (!unknown_capacity && groups.len() > 1).then(|| {
        let smallest = groups.keys().next().copied().unwrap_or(0);
        let largest = groups.keys().next_back().copied().unwrap_or(0);
        groups
            .into_iter()
            .map(|(capacity, (logical, cores))| CoreClass {
                class: if capacity == smallest {
                    "efficiency".into()
                } else if capacity == largest {
                    "performance".into()
                } else {
                    format!("capacity-{capacity}")
                },
                physical_cores: (!unknown_siblings).then_some(cores.len() as u32),
                logical_cores: Some(logical),
            })
            .collect()
    });
    (physical_count, topology)
}

fn meminfo_bytes(meminfo: &str, key: &str) -> Option<u64> {
    let mut fields = values(meminfo, key).next()?.split_whitespace();
    let kib: u64 = fields.next()?.parse().ok()?;
    (fields.next()? == "kB" && fields.next().is_none()).then_some(kib.checked_mul(1024)?)
}

fn smaller(first: Option<u64>, second: Option<u64>) -> Option<u64> {
    match (first, second) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

fn memory_cgroup() -> (Option<u64>, Option<u64>) {
    let Some(cgroup) = read("/proc/self/cgroup") else {
        return (None, None);
    };
    let Some(relative) = cgroup.lines().find_map(|line| line.strip_prefix("0::/")) else {
        return (None, None);
    };
    let Some(mountinfo) = read("/proc/self/mountinfo") else {
        return (None, None);
    };
    let group = Path::new("/").join(relative);
    for line in mountinfo.lines() {
        let Some((mount, kind)) = line.split_once(" - ") else {
            continue;
        };
        if !kind.starts_with("cgroup2 ") {
            continue;
        }
        let fields: Vec<_> = mount.split_whitespace().collect();
        let [_, _, _, mount_root, mount_path, ..] = fields.as_slice() else {
            continue;
        };
        let mount = Path::new(mount_path);
        let relative = if let Ok(relative) = group.strip_prefix(mount_root) {
            relative
        } else if Path::new(relative)
            .components()
            .all(|part| matches!(part, std::path::Component::Normal(_)))
        {
            Path::new(relative)
        } else {
            continue;
        };
        let mut limit = None;
        let mut remaining = None;
        for entry in mount
            .join(relative)
            .ancestors()
            .take_while(|path| path.starts_with(mount))
        {
            if let Some(bound) = number(entry.join("memory.max")) {
                limit = smaller(limit, Some(bound));
                let headroom =
                    number(entry.join("memory.current")).map(|used| bound.saturating_sub(used));
                remaining = smaller(remaining, headroom);
            }
        }
        return (limit, remaining);
    }
    (None, None)
}

fn power() -> Option<Power> {
    let mut online = None;
    let mut battery = None;
    let mut battery_state = None;
    for device in entries("/sys/class/power_supply")? {
        let path = device.path();
        let Some(kind) = read(path.join("type")) else {
            continue;
        };
        match kind.as_str() {
            "Battery" => {
                let candidate = number(path.join("capacity")).filter(|value| *value <= 100);
                battery = battery.or(candidate.map(|value| value as f32));
                battery_state = battery_state.or_else(|| read(path.join("status")));
            }
            "Mains" | "USB" | "USB_C" | "USB_PD" => {
                if let Some(status) = number(path.join("online")) {
                    online = Some(online.unwrap_or(false) || status != 0);
                }
            }
            _ => {}
        }
    }
    let source = match (online, battery_state.as_deref()) {
        (Some(true), _) | (_, Some("Charging")) => Some("ac".into()),
        (_, Some("Discharging")) => Some("battery".into()),
        _ => None,
    };
    (source.is_some() || battery.is_some()).then_some(Power {
        source,
        battery_percent: battery,
    })
}

fn thermal() -> Option<Thermal> {
    let mut sensors = Vec::new();
    if let Some(monitors) = entries("/sys/class/hwmon") {
        for monitor in monitors {
            let path = monitor.path();
            let name = read(path.join("name"))
                .unwrap_or_else(|| monitor.file_name().to_string_lossy().into_owned());
            let Some(files) = entries(&path) else {
                continue;
            };
            for file in files {
                let file_name = file.file_name();
                let Some(sensor) = file_name
                    .to_str()
                    .and_then(|name| name.strip_suffix("_input"))
                    .filter(|name| name.starts_with("temp"))
                else {
                    continue;
                };
                let label =
                    read(path.join(format!("{sensor}_label"))).unwrap_or_else(|| sensor.into());
                if let Some(value) = read(file.path()).and_then(|value| value.parse::<i64>().ok()) {
                    sensors.push(Temperature {
                        name: format!("{name}/{label}"),
                        celsius: value as f64 / 1000.0,
                    });
                }
            }
        }
    }
    if sensors.is_empty() {
        for zone in entries("/sys/class/thermal")? {
            let path = zone.path();
            if let (Some(name), Some(value)) = (
                read(path.join("type")),
                read(path.join("temp")).and_then(|value| value.parse::<i64>().ok()),
            ) {
                sensors.push(Temperature {
                    name,
                    celsius: value as f64 / 1000.0,
                });
            }
        }
    }
    Some(Thermal {
        state: None,
        sensors,
    })
}

fn gpus() -> Option<Vec<Gpu>> {
    let drm = entries("/sys/class/drm");
    let mut devices = Vec::new();
    if std::env::var_os("CUDA_VISIBLE_DEVICES").is_none() {
        devices.extend(driver_devices("cuda"));
    }
    if [
        "ROCR_VISIBLE_DEVICES",
        "HIP_VISIBLE_DEVICES",
        "CUDA_VISIBLE_DEVICES",
        "GPU_DEVICE_ORDINAL",
    ]
    .iter()
    .all(|name| std::env::var_os(name).is_none())
    {
        devices.extend(driver_devices("hip"));
    }
    let detected_compute = !devices.is_empty();
    let mut reported_pci: BTreeSet<_> = devices.iter().filter_map(|(pci, _)| pci.clone()).collect();
    let mut report: Vec<_> = devices.into_iter().map(|(_, gpu)| gpu).collect();
    if let Some(cards) = drm {
        for card in cards {
            let name = card.file_name();
            if !name
                .to_str()
                .and_then(|value| value.strip_prefix("card"))
                .is_some_and(|num| !num.is_empty() && num.bytes().all(|b| b.is_ascii_digit()))
            {
                continue;
            }
            let path = card.path().join("device");
            let Some(device) = path.canonicalize().ok() else {
                continue;
            };
            let id = device
                .file_name()
                .unwrap_or(&name)
                .to_string_lossy()
                .into_owned();
            if !reported_pci.insert(id.clone()) {
                continue;
            }
            let vendor_id = read(path.join("vendor")).unwrap_or_default();
            let vendor = match vendor_id.as_str() {
                "0x1002" => "AMD",
                "0x10de" => "NVIDIA",
                "0x8086" => "Intel",
                _ => "unknown",
            };
            let model = read(path.join("product_name"))
                .or_else(|| read(path.join("device")).map(|device| format!("{vendor} {device}")))
                .unwrap_or_else(|| id.clone());
            report.push(Gpu {
                id: format!("drm:{id}"),
                model,
                vendor: vendor.into(),
                backend: None,
                selector: None,
                compute_capability: None,
                compute_units: None,
                compute_unit_kind: None,
                memory_bytes: number(path.join("mem_info_vram_total")).filter(|bytes| *bytes > 0),
                memory_budget_bytes: None,
                unified_memory: None,
            });
        }
    } else if !detected_compute {
        return None;
    }
    report.sort_by(|a, b| a.id.cmp(&b.id));
    Some(report)
}

struct Library(*mut c_void);

impl Library {
    fn open(name: &CStr) -> Option<Self> {
        // SAFETY: name is a valid C string, and the handle is closed by Drop.
        let handle = unsafe { libc::dlopen(name.as_ptr(), libc::RTLD_NOW | libc::RTLD_LOCAL) };
        (!handle.is_null()).then_some(Self(handle))
    }
    fn symbol<F: Copy>(&self, name: &CStr) -> Option<F> {
        // SAFETY: self owns a live loader handle.
        let pointer = unsafe { libc::dlsym(self.0, name.as_ptr()) };
        if pointer.is_null() || std::mem::size_of::<F>() != std::mem::size_of_val(&pointer) {
            return None;
        }
        // SAFETY: callers specify the driver header signature for each symbol;
        // the function pointer is used only while self is still live.
        Some(unsafe { std::mem::transmute_copy(&pointer) })
    }
}

impl Drop for Library {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: self uniquely owns the loader handle.
            unsafe { libc::dlclose(self.0) };
        }
    }
}

fn driver_devices(backend: &str) -> Vec<(Option<String>, Gpu)> {
    type Init = unsafe extern "C" fn(u32) -> c_int;
    type Count = unsafe extern "C" fn(*mut c_int) -> c_int;
    type Device = unsafe extern "C" fn(*mut c_int, c_int) -> c_int;
    type Name = unsafe extern "C" fn(*mut c_char, c_int, c_int) -> c_int;
    type Memory = unsafe extern "C" fn(*mut usize, c_int) -> c_int;
    type Attribute = unsafe extern "C" fn(*mut c_int, c_int, c_int) -> c_int;
    // CU_DEVICE_ATTRIBUTE_INTEGRATED from the CUDA Driver API.
    const CUDA_INTEGRATED: c_int = 18;
    const CUDA_MULTIPROCESSOR_COUNT: c_int = 16;
    type Capability = unsafe extern "C" fn(*mut c_int, *mut c_int, c_int) -> c_int;

    let cuda = backend == "cuda";
    let library = if cuda {
        Library::open(c"libcuda.so.1")
    } else {
        Library::open(c"libamdhip64.so")
            .or_else(|| Library::open(c"libamdhip64.so.7"))
            .or_else(|| Library::open(c"libamdhip64.so.6"))
            .or_else(|| Library::open(c"libamdhip64.so.5"))
    };
    let Some(library) = library else {
        return Vec::new();
    };
    let init: Option<Init> = library.symbol(if cuda { c"cuInit" } else { c"hipInit" });
    let count: Option<Count> = library.symbol(if cuda {
        c"cuDeviceGetCount"
    } else {
        c"hipGetDeviceCount"
    });
    let device: Option<Device> = library.symbol(c"cuDeviceGet");
    let name: Option<Name> = library.symbol(if cuda {
        c"cuDeviceGetName"
    } else {
        c"hipDeviceGetName"
    });
    let memory: Option<Memory> = library.symbol(if cuda {
        c"cuDeviceTotalMem_v2"
    } else {
        c"hipDeviceTotalMem"
    });
    let pci: Option<Name> = library.symbol(if cuda {
        c"cuDeviceGetPCIBusId"
    } else {
        c"hipDeviceGetPCIBusId"
    });
    let attribute: Option<Attribute> = library.symbol(c"cuDeviceGetAttribute");
    let capability: Option<Capability> = library.symbol(if cuda {
        c"cuDeviceComputeCapability"
    } else {
        c"hipDeviceComputeCapability"
    });
    let (Some(init), Some(count), Some(name)) = (init, count, name) else {
        return Vec::new();
    };
    let mut length = 0;
    // SAFETY: functions use their driver ABI, receive valid outputs, and library remains loaded.
    unsafe {
        if init(0) != 0 || count(&mut length) != 0 {
            return Vec::new();
        }
        (0..length.clamp(0, 64))
            .filter_map(|index| {
                let mut handle = index;
                if cuda && device?(&mut handle, index) != 0 {
                    return None;
                }
                let model = driver_string(name, handle)?;
                let mut bytes = 0usize;
                let memory_bytes = memory
                    .filter(|memory| memory(&mut bytes, handle) == 0 && bytes > 0)
                    .map(|_| bytes as u64);
                let mut integrated = 0;
                let unified_memory = cuda
                    .then_some(attribute)
                    .flatten()
                    .filter(|attribute| attribute(&mut integrated, CUDA_INTEGRATED, handle) == 0)
                    .map(|_| integrated != 0);
                let mut units = 0;
                let compute_units = cuda
                    .then_some(attribute)
                    .flatten()
                    .filter(|attribute| {
                        attribute(&mut units, CUDA_MULTIPROCESSOR_COUNT, handle) == 0 && units > 0
                    })
                    .map(|_| units as u32);
                let (mut major, mut minor) = (0, 0);
                let compute_capability = capability
                    .filter(|capability| {
                        capability(&mut major, &mut minor, handle) == 0 && major > 0
                    })
                    .map(|_| format!("{major}.{minor}"));
                let pci = pci
                    .and_then(|pci| driver_string(pci, handle))
                    .map(|pci| pci.to_ascii_lowercase());
                Some((
                    pci,
                    Gpu {
                        id: format!("{backend}:{index}"),
                        model,
                        vendor: if cuda { "NVIDIA".into() } else { "AMD".into() },
                        backend: Some(backend.into()),
                        selector: Some(index.to_string()),
                        compute_capability,
                        compute_units,
                        compute_unit_kind: compute_units.map(|_| "streaming_multiprocessor".into()),
                        memory_bytes,
                        memory_budget_bytes: memory_bytes,
                        unified_memory,
                    },
                ))
            })
            .collect()
    }
}

unsafe fn driver_string(
    call: unsafe extern "C" fn(*mut c_char, c_int, c_int) -> c_int,
    device: c_int,
) -> Option<String> {
    let mut bytes = [0; 256];
    // SAFETY: bytes is writable and the driver ABI receives its exact capacity.
    if unsafe { call(bytes.as_mut_ptr().cast(), bytes.len() as c_int, device) } != 0 {
        return None;
    }
    let string = CStr::from_bytes_until_nul(&bytes).ok()?.to_str().ok()?;
    (!string.is_empty()).then(|| string.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_partial_linux_inventory_without_inventing_values() {
        let info = "processor : 0\nCPU implementer : 0x41\nCPU part : 0xd0c\nFeatures : fp asimd aes\n\nprocessor : 1\nFeatures : fp asimd";
        assert_eq!(
            cpu_model(info).as_deref(),
            Some("ARM implementer 0x41, part 0xd0c")
        );
        assert_eq!(
            instruction_sets(info),
            Some(vec!["asimd".into(), "fp".into()])
        );
        assert_eq!(proc_physical_cores(info), None);
        assert_eq!(meminfo_bytes("MemAvailable: 13 kB", "MemTotal"), None);
        assert_eq!(
            meminfo_bytes("MemAvailable: 13 kB", "MemAvailable"),
            Some(13312)
        );
        assert_eq!(cpu_list("0-2,5"), Some(BTreeSet::from([0, 1, 2, 5])));
        assert_eq!(cpu_list("8-4"), None);
    }
}
