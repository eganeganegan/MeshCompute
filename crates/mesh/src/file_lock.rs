use std::{
    fs::{File, OpenOptions},
    os::{fd::AsRawFd, unix::fs::OpenOptionsExt},
    path::Path,
};

use anyhow::{Context, Result, ensure};

/// One owner, even when concurrent process creation temporarily duplicates its fd.
pub(crate) struct FileLock(File);

impl FileLock {
    pub(crate) fn acquire(path: &Path) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
            .with_context(|| format!("opening lock {}", path.display()))?;
        ensure!(file.metadata()?.is_file(), "lock must be a regular file");
        // SAFETY: file owns a valid descriptor and retains it until this guard drops.
        ensure!(
            unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0,
            "locking {}: {}",
            path.display(),
            std::io::Error::last_os_error()
        );
        Ok(Self(file))
    }
}

impl Drop for FileLock {
    fn drop(&mut self) {
        // SAFETY: this guard owns the locked descriptor. Explicit unlock is
        // necessary: close alone retains flock while a forked child or dup holds
        // the same open-file description, even with close-on-exec enabled.
        unsafe { libc::flock(self.0.as_raw_fd(), libc::LOCK_UN) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drop_releases_ownership_while_an_inherited_descriptor_remains_open() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("owner.lock");
        let owner = FileLock::acquire(&path).unwrap();
        let inherited = owner.0.try_clone().unwrap();
        assert!(FileLock::acquire(&path).is_err());
        drop(owner);
        let successor = FileLock::acquire(&path).unwrap();
        drop(inherited);
        assert!(FileLock::acquire(&path).is_err());
        drop(successor);
        FileLock::acquire(&path).unwrap();
    }
}
