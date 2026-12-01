use std::{
    io,
    path::{Path, PathBuf},
};

use mesh_protocol::v1::Reservation;
use tokio::process::Command;

#[cfg(target_os = "linux")]
use linux::Scope;

#[cfg(not(target_os = "linux"))]
struct Scope;

pub(crate) fn validate(root: &Path) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    return linux::validate(root);
    #[cfg(not(target_os = "linux"))]
    {
        let _ = root;
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "cgroup v2 enforcement requires Linux",
        ))
    }
}

pub(crate) struct Limits(Option<Scope>);

impl Limits {
    pub(crate) async fn create(
        root: Option<PathBuf>,
        reservation: &Reservation,
        job: u64,
        attempt: u32,
    ) -> io::Result<Self> {
        let Some(root) = root else {
            return Ok(Self(None));
        };
        #[cfg(target_os = "linux")]
        {
            let cpus = reservation.cpus;
            let memory = reservation.memory_bytes;
            let scope = tokio::task::spawn_blocking(move || {
                Scope::create(&root, job, attempt, cpus, memory)
            })
            .await??;
            Ok(Self(Some(scope)))
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (reservation, job, attempt);
            validate(&root)?;
            Ok(Self(None))
        }
    }

    pub(crate) fn attach(&self, command: &mut Command) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        if let Some(scope) = &self.0 {
            scope.attach(command)?;
        }
        #[cfg(not(target_os = "linux"))]
        let _ = (command, &self.0);
        Ok(())
    }

    pub(crate) async fn kill(&self) {
        #[cfg(target_os = "linux")]
        if let Some(scope) = &self.0 {
            let path = scope.path().to_owned();
            let _ = tokio::task::spawn_blocking(move || linux::kill(&path)).await;
        }
    }

    pub(crate) async fn cleanup(self) {
        #[cfg(target_os = "linux")]
        if let Some(scope) = self.0 {
            let _ = tokio::task::spawn_blocking(move || drop(scope)).await;
        }
    }
}

#[cfg(any(target_os = "linux", test))]
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
mod linux {
    use super::*;
    use std::{
        ffi::CString,
        fs::{self, OpenOptions},
        os::{fd::AsRawFd, unix::ffi::OsStrExt},
        time::Duration,
    };

    pub(super) fn validate(root: &Path) -> io::Result<()> {
        let name = CString::new(root.as_os_str().as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid cgroup path"))?;
        let mut stats = std::mem::MaybeUninit::<libc::statfs>::uninit();
        // SAFETY: statfs receives a NUL-terminated path and writable output.
        if unsafe { libc::statfs(name.as_ptr(), stats.as_mut_ptr()) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: statfs succeeded and initialized the output.
        if unsafe { stats.assume_init() }.f_type != 0x6367_7270 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cgroup root is not a cgroup v2 filesystem",
            ));
        }
        let subtree = fs::read_to_string(root.join("cgroup.subtree_control"))?;
        if !["cpu", "memory"]
            .iter()
            .all(|name| subtree.split_whitespace().any(|value| value == *name))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "delegate cpu and memory in cgroup.subtree_control",
            ));
        }
        // Probe the child directory and check write access before advertising enforcement.
        let scope = Scope::create(root, 0, 0, 1, 0)?;
        OpenOptions::new()
            .write(true)
            .open(scope.path().join("cgroup.procs"))?;
        Ok(())
    }

    pub(super) struct Scope(PathBuf);

    impl Scope {
        pub(super) fn path(&self) -> &Path {
            &self.0
        }

        pub(super) fn create(
            root: &Path,
            job: u64,
            attempt: u32,
            cpus: u32,
            memory: u64,
        ) -> io::Result<Self> {
            let nonce =
                crate::random::<8>().map_err(|error| io::Error::other(error.to_string()))?;
            let path = root.join(format!(
                "mesh-{}-{job}-{attempt}-{}",
                std::process::id(),
                hex::encode(nonce)
            ));
            fs::create_dir(&path)?;
            let scope = Self(path);
            fs::write(
                scope.path().join("cpu.max"),
                format!("{} 100000", u64::from(cpus) * 100_000),
            )?;
            if memory != 0 {
                fs::write(scope.path().join("memory.max"), memory.to_string())?;
            }
            OpenOptions::new()
                .write(true)
                .open(scope.path().join("cgroup.kill"))?;
            Ok(scope)
        }

        pub(super) fn attach(&self, command: &mut Command) -> io::Result<()> {
            let procs = OpenOptions::new()
                .write(true)
                .open(self.path().join("cgroup.procs"))?;
            // SAFETY: the hook uses async-signal-safe write before exec; the
            // captured descriptor stays valid through fork and is close-on-exec.
            unsafe {
                command.pre_exec(move || {
                    if libc::write(procs.as_raw_fd(), b"0".as_ptr().cast(), 1) != 1 {
                        return Err(io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
            Ok(())
        }
    }

    pub(super) fn kill(path: &Path) {
        if let Err(error) = fs::write(path.join("cgroup.kill"), "1") {
            tracing::warn!(
                "mesh worker: cannot kill cgroup {}: {error}",
                path.display()
            );
        }
    }

    impl Drop for Scope {
        fn drop(&mut self) {
            let _ = fs::write(self.path().join("cgroup.kill"), "1");
            for _ in 0..25 {
                match fs::remove_dir(self.path()) {
                    Ok(()) => return,
                    Err(error) if error.raw_os_error() == Some(libc::EBUSY) => {
                        std::thread::sleep(Duration::from_millis(20));
                    }
                    Err(error) => {
                        tracing::warn!(
                            "mesh worker: removing cgroup {}: {error}",
                            self.path().display()
                        );
                        return;
                    }
                }
            }
            tracing::warn!(
                "mesh worker: cgroup {} remained busy",
                self.path().display()
            );
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn enters_and_limits_a_delegated_cgroup() {
        let Some(root) = std::env::var_os("MESH_TEST_CGROUP_ROOT").map(std::path::PathBuf::from)
        else {
            return;
        };
        super::validate(&root).unwrap();
        let reservation = mesh_protocol::v1::Reservation {
            cpus: 1,
            memory_bytes: 64 * 1024 * 1024,
            ..Default::default()
        };
        let limits = super::Limits::create(Some(root), &reservation, 1, 1)
            .await
            .unwrap();
        let path = limits.0.as_ref().unwrap().path().to_owned();
        assert_eq!(
            std::fs::read_to_string(path.join("cpu.max"))
                .unwrap()
                .trim(),
            "100000 100000"
        );
        assert_eq!(
            std::fs::read_to_string(path.join("memory.max"))
                .unwrap()
                .trim(),
            "67108864"
        );
        let mut command = tokio::process::Command::new("/bin/cat");
        command.arg("/proc/self/cgroup");
        limits.attach(&mut command).unwrap();
        let output = command.output().await.unwrap();
        assert!(output.status.success());
        let actual = std::str::from_utf8(&output.stdout).unwrap();
        assert!(
            actual
                .trim_end()
                .ends_with(path.file_name().unwrap().to_str().unwrap())
        );
        limits.cleanup().await;
        assert!(!path.exists());
    }

    #[test]
    fn rejects_non_cgroup_directory() {
        assert!(super::linux::validate(&std::env::temp_dir()).is_err());
    }
}
