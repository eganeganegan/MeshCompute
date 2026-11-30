//! Local resource discovery for MeshCompute workers.

use std::{
    collections::BTreeSet,
    env,
    ffi::CStr,
    io,
    num::NonZeroUsize,
    os::unix::{ffi::OsStrExt, fs::PermissionsExt},
    path::Path,
    thread,
};

use serde::Serialize;

mod calibration;
mod telemetry;
#[cfg(any(target_os = "linux", test))]
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
mod telemetry_linux;
pub use telemetry::{
    DeviceValue, PowerSource, Reading, ReadingKind, Telemetry, TelemetrySampler, ThermalLevel,
};
#[cfg(any(target_os = "linux", test))]
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
mod linux;
#[cfg(target_os = "macos")]
mod macos;

pub use calibration::{Calibration, calibrate};

/// A point-in-time inventory visible to the worker.
#[derive(Debug, Serialize)]
pub struct Hardware {
    pub os: &'static str,
    pub arch: &'static str,
    pub cpu_parallelism: NonZeroUsize,
    pub cpu_model: Option<String>,
    pub physical_cores: Option<u32>,
    pub logical_cores: Option<u32>,
    pub instruction_sets: Option<Vec<String>>,
    pub core_topology: Option<Vec<CoreClass>>,
    pub system_memory_bytes: Option<u64>,
    pub available_memory_bytes: Option<u64>,
    pub memory_limit_bytes: Option<u64>,
    pub storage: Option<Storage>,
    pub gpus: Option<Vec<Gpu>>,
    pub unified_memory: Option<bool>,
    pub backends: Vec<String>,
    pub executables: Vec<Executable>,
    pub network_interfaces: Option<Vec<NetworkInterface>>,
    pub power: Option<Power>,
    pub thermal: Option<Thermal>,
}

#[derive(Debug, Serialize)]
pub struct CoreClass {
    pub class: String,
    pub physical_cores: Option<u32>,
    pub logical_cores: Option<u32>,
}

#[derive(Debug, Serialize)]
pub struct Storage {
    pub path: String,
    pub total_bytes: u64,
    pub available_bytes: u64,
}

#[derive(Debug, serde::Deserialize, Serialize)]
pub struct Gpu {
    pub id: String,
    pub model: String,
    pub vendor: String,
    pub backend: Option<String>,
    pub selector: Option<String>,
    pub compute_capability: Option<String>,
    pub compute_units: Option<u32>,
    pub compute_unit_kind: Option<String>,
    pub memory_bytes: Option<u64>,
    pub memory_budget_bytes: Option<u64>,
    pub unified_memory: Option<bool>,
}

#[derive(Debug, Serialize)]
pub struct Executable {
    pub name: String,
    pub path: String,
}

#[derive(Debug, Serialize)]
pub struct NetworkInterface {
    pub name: String,
    pub up: bool,
    pub loopback: bool,
    pub addresses: Vec<String>,
}

#[derive(Debug, serde::Deserialize, Serialize)]
pub struct Power {
    pub source: Option<String>,
    pub battery_percent: Option<f32>,
}

#[derive(Debug, serde::Deserialize, Serialize)]
pub struct Thermal {
    pub state: Option<String>,
    pub sensors: Vec<Temperature>,
}

#[derive(Debug, serde::Deserialize, Serialize)]
pub struct Temperature {
    pub name: String,
    pub celsius: f64,
}

#[derive(Default)]
struct Platform {
    cpu_model: Option<String>,
    physical_cores: Option<u32>,
    logical_cores: Option<u32>,
    instruction_sets: Option<Vec<String>>,
    core_topology: Option<Vec<CoreClass>>,
    system_memory_bytes: Option<u64>,
    available_memory_bytes: Option<u64>,
    memory_limit_bytes: Option<u64>,
    gpus: Option<Vec<Gpu>>,
    unified_memory: Option<bool>,
    power: Option<Power>,
    thermal: Option<Thermal>,
}

const SCIENTIFIC: &[&str] = &[
    "gromacs", "gmx", "gmx_mpi", "charmm", "lmp", "lammps", "namd2", "namd3", "orca", "pw.x",
    "qvina2", "vina", "python3", "julia", "Rscript",
];

impl Hardware {
    /// Samples hardware and OS telemetry. Missing measurements are represented by `None`.
    pub fn discover() -> io::Result<Self> {
        Self::discover_in(&env::current_dir()?, &[])
    }

    /// Inspect the filesystem containing `path` and any additional named commands.
    pub fn discover_in(path: &Path, extra_executables: &[String]) -> io::Result<Self> {
        #[cfg(target_os = "linux")]
        let platform = linux::discover();
        #[cfg(target_os = "macos")]
        let platform = macos::discover();
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let platform = Platform::default();

        let mut backends = BTreeSet::from(["native".to_owned()]);
        if let Some(gpus) = &platform.gpus {
            backends.extend(gpus.iter().filter_map(|gpu| gpu.backend.clone()));
        }
        Ok(Self {
            os: env::consts::OS,
            arch: env::consts::ARCH,
            cpu_parallelism: thread::available_parallelism()?,
            cpu_model: platform.cpu_model,
            physical_cores: platform.physical_cores,
            logical_cores: platform.logical_cores,
            instruction_sets: platform.instruction_sets,
            core_topology: platform.core_topology,
            system_memory_bytes: platform.system_memory_bytes,
            available_memory_bytes: platform.available_memory_bytes,
            memory_limit_bytes: platform.memory_limit_bytes,
            storage: storage(path),
            gpus: platform.gpus,
            unified_memory: platform.unified_memory,
            backends: backends.into_iter().collect(),
            executables: executables(extra_executables),
            network_interfaces: interfaces(),
            power: platform.power,
            thermal: platform.thermal,
        })
    }
}

fn executables(extra: &[String]) -> Vec<Executable> {
    let Some(path) = env::var_os("PATH") else {
        return Vec::new();
    };
    let mut names: BTreeSet<_> = SCIENTIFIC.iter().copied().collect();
    names.extend(extra.iter().map(String::as_str));
    let mut commands = Vec::new();
    for name in names {
        if let Some(executable) = find_executable(name, &path) {
            commands.push(Executable {
                name: name.into(),
                path: executable,
            });
        } else if name == "gromacs" {
            if let Some(executable) = ["gmx", "gmx_mpi"]
                .iter()
                .find_map(|name| find_executable(name, &path))
            {
                commands.push(Executable {
                    name: name.into(),
                    path: executable,
                });
            }
        }
    }
    commands
}

fn find_executable(name: &str, path: &std::ffi::OsStr) -> Option<String> {
    if name.is_empty() || name.contains('/') {
        return None;
    }
    env::split_paths(path)
        .map(|directory| directory.join(name))
        .find_map(|candidate| {
            let metadata = candidate.metadata().ok()?;
            let c_path = std::ffi::CString::new(candidate.as_os_str().as_bytes()).ok()?;
            // SAFETY: c_path is a live NUL-terminated path.
            let executable = unsafe { libc::access(c_path.as_ptr(), libc::X_OK) } == 0;
            (metadata.is_file() && metadata.permissions().mode() & 0o111 != 0 && executable)
                .then(|| candidate.to_string_lossy().into_owned())
        })
}

fn storage(path: &Path) -> Option<Storage> {
    let name = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut stats = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: the path is NUL-terminated and stats has writable storage.
    if unsafe { libc::statfs(name.as_ptr(), stats.as_mut_ptr()) } != 0 {
        return None;
    }
    // SAFETY: statfs initialized the structure on success.
    let stats = unsafe { stats.assume_init() };
    #[cfg(target_os = "linux")]
    let scale = if stats.f_frsize > 0 {
        stats.f_frsize
    } else {
        stats.f_bsize
    };
    #[cfg(target_os = "linux")]
    let scale = u64::try_from(scale).ok()?;
    #[cfg(not(target_os = "linux"))]
    let scale = u64::from(stats.f_bsize);
    Some(Storage {
        path: path.to_string_lossy().into_owned(),
        total_bytes: stats.f_blocks.checked_mul(scale)?,
        available_bytes: stats.f_bavail.checked_mul(scale)?,
    })
}

fn interfaces() -> Option<Vec<NetworkInterface>> {
    use std::{
        collections::BTreeMap,
        net::{Ipv4Addr, Ipv6Addr},
    };
    let mut list = std::ptr::null_mut();
    // SAFETY: libc stores the allocated list in list; the guard frees it.
    if unsafe { libc::getifaddrs(&mut list) } != 0 {
        return None;
    }
    struct Addresses(*mut libc::ifaddrs);
    impl Drop for Addresses {
        fn drop(&mut self) {
            // SAFETY: this guard owns the list returned by getifaddrs.
            unsafe { libc::freeifaddrs(self.0) };
        }
    }
    let guard = Addresses(list);
    let mut map = BTreeMap::new();
    let mut current = guard.0;
    while !current.is_null() {
        // SAFETY: the item, name, and any address belong to the valid list.
        let interface = unsafe { &*current };
        current = interface.ifa_next;
        let name = unsafe { CStr::from_ptr(interface.ifa_name) }
            .to_string_lossy()
            .into_owned();
        let info = map.entry(name.clone()).or_insert_with(|| NetworkInterface {
            name,
            up: interface.ifa_flags & libc::IFF_UP as u32 != 0,
            loopback: interface.ifa_flags & libc::IFF_LOOPBACK as u32 != 0,
            addresses: Vec::new(),
        });
        let Some(address) = (unsafe { interface.ifa_addr.as_ref() }) else {
            continue;
        };
        let ip = match i32::from(address.sa_family) {
            libc::AF_INET => {
                // SAFETY: family identifies a sockaddr_in.
                let address = unsafe { &*interface.ifa_addr.cast::<libc::sockaddr_in>() };
                Ipv4Addr::from(address.sin_addr.s_addr.to_ne_bytes()).to_string()
            }
            libc::AF_INET6 => {
                // SAFETY: family identifies a sockaddr_in6.
                let address = unsafe { &*interface.ifa_addr.cast::<libc::sockaddr_in6>() };
                Ipv6Addr::from(address.sin6_addr.s6_addr).to_string()
            }
            _ => continue,
        };
        if !info.addresses.contains(&ip) {
            info.addresses.push(ip);
        }
    }
    Some(map.into_values().collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discovers_actual_worker_platform() {
        let report = Hardware::discover().unwrap();
        assert_eq!(
            (report.os, report.arch),
            (env::consts::OS, env::consts::ARCH)
        );
        assert!(report.backends.iter().any(|backend| backend == "native"));
        let filesystem = report.storage.unwrap();
        assert!(filesystem.total_bytes > 0);
        assert!(filesystem.available_bytes <= filesystem.total_bytes);
        assert!(
            report
                .network_interfaces
                .unwrap()
                .iter()
                .any(|interface| interface.loopback)
        );
        if let (Some(total), Some(available)) =
            (report.system_memory_bytes, report.available_memory_bytes)
        {
            assert!(available <= total);
        }
    }
}
