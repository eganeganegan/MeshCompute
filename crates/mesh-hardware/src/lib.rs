//! Local resource discovery for MeshCompute workers.

use std::{env::consts, io, num::NonZeroUsize, thread};

/// A point-in-time inventory of the environment visible to a worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hardware {
    /// The OS targeted by the worker executable.
    pub os: &'static str,
    /// The architecture targeted by the worker executable.
    pub arch: &'static str,
    /// The standard library's estimate of available CPU parallelism.
    pub cpu_parallelism: NonZeroUsize,
    /// Total system memory visible to the worker, in bytes, when obtainable.
    pub system_memory_bytes: Option<u64>,
}

impl Hardware {
    /// Detects local resources.
    ///
    /// Returns an error if the available CPU parallelism cannot be determined.
    /// An unavailable system memory reading is represented by `None`.
    pub fn discover() -> io::Result<Self> {
        Ok(Self {
            os: consts::OS,
            arch: consts::ARCH,
            cpu_parallelism: thread::available_parallelism()?,
            system_memory_bytes: system_memory_bytes(),
        })
    }
}

#[cfg(target_os = "linux")]
fn system_memory_bytes() -> Option<u64> {
    let meminfo = std::fs::read_to_string("/proc/meminfo").ok()?;
    parse_linux_meminfo(&meminfo)
}

#[cfg(any(target_os = "linux", test))]
fn parse_linux_meminfo(meminfo: &str) -> Option<u64> {
    let fields = meminfo
        .lines()
        .find_map(|line| line.strip_prefix("MemTotal:"))?;
    let mut fields = fields.split_ascii_whitespace();
    let kib = fields.next()?.parse::<u64>().ok()?;
    if kib == 0 || fields.next()? != "kB" || fields.next().is_some() {
        return None;
    }
    kib.checked_mul(1024)
}

#[cfg(target_os = "macos")]
fn system_memory_bytes() -> Option<u64> {
    use std::{mem::size_of, ptr};

    let mut mib = [libc::CTL_HW, libc::HW_MEMSIZE];
    let mut bytes = 0u64;
    let mut size = size_of::<u64>();

    // SAFETY: The MIB contains two initialized integers, and oldp points to
    // a writable u64 whose buffer size is supplied through oldlenp. Passing
    // null with length zero for newp makes the request read-only.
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

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn system_memory_bytes() -> Option<u64> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_linux_total_memory_and_converts_to_bytes() {
        let meminfo = "MemFree: 23456 kB\nMemTotal:   16777216 kB\nMemAvailable: 11000 kB\n";
        assert_eq!(parse_linux_meminfo(meminfo), Some(16 * 1024u64.pow(3)));
    }

    #[test]
    fn rejects_unusable_linux_memory_values() {
        for meminfo in [
            "",
            "MemAvailable: 1000 kB",
            "MemTotal: abc kB",
            "MemTotal: 0 kB",
            "MemTotal: 16 MB",
            "MemTotal: 16",
            "MemTotal: 16 kB extra",
            "MemTotal: 18446744073709551615 kB",
        ] {
            assert_eq!(parse_linux_meminfo(meminfo), None, "{meminfo:?}");
        }
    }
}
