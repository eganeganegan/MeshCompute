use std::{
    ffi::{CStr, CString, OsStr},
    fs::{self, File},
    io,
    os::{
        fd::{AsRawFd, FromRawFd, IntoRawFd},
        unix::{
            ffi::OsStrExt,
            fs::{MetadataExt, PermissionsExt},
        },
    },
    path::{Component, Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

use serde::{Deserialize, Serialize};

use crate::{ArtifactKind, Descriptor, Digest, Pin, Store};

static WORK_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct InputSpec {
    pub digest: Digest,
    pub target: PathBuf,
    pub executable: bool,
    pub directory: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct OutputSpec {
    pub path: PathBuf,
    pub kind: ArtifactKind,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DirectoryManifest {
    pub version: u32,
    pub entries: Vec<DirectoryEntry>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub directories: Vec<PathBuf>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DirectoryEntry {
    pub path: PathBuf,
    pub digest: Digest,
    pub size: u64,
    pub executable: bool,
}

impl DirectoryManifest {
    pub fn read(store: &Store, digest: Digest) -> io::Result<Self> {
        let bytes = read_small(store, digest, 16 * 1024 * 1024)?;
        let (actual, _) = Digest::hash_reader(bytes.as_slice())?;
        if actual != digest {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "directory manifest digest mismatch",
            ));
        }
        Self::parse(&bytes)
    }

    /// Parse the same bounded, validated format used at the staging boundary.
    pub fn parse(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() > 16 * 1024 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "directory manifest exceeds 16 MiB",
            ));
        }
        let manifest: Self = serde_json::from_slice(bytes).map_err(io::Error::other)?;
        if manifest.version != 1
            || manifest
                .entries
                .len()
                .saturating_add(manifest.directories.len())
                > 100_000
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unsupported or oversized directory manifest",
            ));
        }
        let mut paths = std::collections::BTreeSet::new();
        for entry in &manifest.entries {
            validate_relative(&entry.path)?;
            if !paths.insert(entry.path.as_path()) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "duplicate directory member",
                ));
            }
        }
        if paths.iter().any(|path| {
            path.ancestors()
                .skip(1)
                .any(|parent| paths.contains(parent))
        }) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "overlapping directory members",
            ));
        }
        let mut directories = std::collections::BTreeSet::new();
        for directory in &manifest.directories {
            validate_relative(directory)?;
            if !directories.insert(directory)
                || directory.ancestors().any(|path| paths.contains(path))
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "overlapping directory members",
                ));
            }
        }
        Ok(manifest)
    }
}

pub struct StagingArea {
    store: Store,
    root: PathBuf,
    pins: Vec<Pin>,
    directory: File,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub struct CheckpointGeneration {
    device: u64,
    inode: u64,
    size: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

pub struct CheckpointFile {
    file: File,
    generation: CheckpointGeneration,
}

impl CheckpointFile {
    pub fn generation(&self) -> CheckpointGeneration {
        self.generation
    }

    pub fn snapshot(mut self, store: &Store) -> io::Result<Descriptor> {
        store.ingest_file(&mut self.file, ArtifactKind::Checkpoint)
    }
}

impl StagingArea {
    pub fn create(store: Store, label: &str) -> io::Result<Self> {
        if label.is_empty()
            || label.len() > 128
            || !label
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid staging label",
            ));
        }
        let unique = WORK_ID.fetch_add(1, Ordering::Relaxed);
        let root = store
            .root()
            .join("work")
            .join(format!("{label}-{}-{unique}", std::process::id()));
        use std::os::unix::fs::DirBuilderExt;
        fs::DirBuilder::new().mode(0o700).create(&root)?;
        let directory = File::open(&root)?;
        Ok(Self {
            store,
            root,
            pins: Vec::new(),
            directory,
        })
    }

    pub fn path(&self) -> &Path {
        &self.root
    }

    pub fn stage(&mut self, input: &InputSpec) -> io::Result<()> {
        validate_relative(&input.target)?;
        let pin = self.store.pin(input.digest)?;
        let destination = self.root.join(&input.target);
        if input.directory {
            if input.executable {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "a directory manifest cannot be executable",
                ));
            }
            fs::create_dir_all(&destination)?;
            let manifest = DirectoryManifest::read(&self.store, input.digest)?;
            for directory in manifest.directories {
                fs::create_dir_all(destination.join(directory))?;
            }
            for entry in manifest.entries {
                validate_relative(&entry.path)?;
                let child = self.store.descriptor(entry.digest).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::NotFound,
                        format!("directory member {} is not cached", entry.digest),
                    )
                })?;
                if child.size != entry.size {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "directory member descriptor mismatch",
                    ));
                }
                self.pins.push(self.store.pin(entry.digest)?);
                let target = destination.join(&entry.path);
                self.store.materialize(entry.digest, &target)?;
                set_mode(&target, entry.executable)?;
            }
        } else {
            self.store.materialize(input.digest, &destination)?;
            set_mode(&destination, input.executable)?;
        }
        self.pins.push(pin);
        Ok(())
    }

    pub fn collect(&self, output: &OutputSpec) -> io::Result<Descriptor> {
        self.collect_into(output, &self.store)
    }

    pub fn collect_into(&self, output: &OutputSpec, store: &Store) -> io::Result<Descriptor> {
        validate_relative(&output.path)?;
        let mut file = open_relative(&self.directory, &output.path)?;
        let metadata = file.metadata()?;
        if metadata.is_file() {
            require_single_link(&metadata)?;
            return store.ingest_file(&mut file, output.kind);
        }
        if metadata.is_dir() {
            return self.collect_directory(file, store);
        }
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "output must be a regular file or directory",
        ))
    }

    /// Open one immutable generation through a directory-relative descriptor.
    pub fn open_checkpoint(&self, path: &Path) -> io::Result<CheckpointFile> {
        validate_relative(path)?;
        let file = open_relative(&self.directory, path)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "checkpoint must be a regular file",
            ));
        }
        require_single_link(&metadata)?;
        let generation = CheckpointGeneration {
            device: metadata.dev(),
            inode: metadata.ino(),
            size: metadata.len(),
            modified: (metadata.mtime(), metadata.mtime_nsec()),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
        };
        Ok(CheckpointFile { file, generation })
    }

    fn collect_directory(&self, directory: File, store: &Store) -> io::Result<Descriptor> {
        let mut pending = vec![PathBuf::new()];
        let mut entries = Vec::new();
        let mut directories = Vec::new();
        let mut file_count = 0;
        while let Some(relative) = pending.pop() {
            let dir = open_relative(&directory, &relative)?;
            for name in directory_names(dir)? {
                file_count += 1;
                if file_count > 100_000 {
                    return Err(io::Error::other("directory output exceeds entry limit"));
                }
                let child_relative = relative.join(name);
                validate_relative(&child_relative)?;
                let mut file = open_relative(&directory, &child_relative)?;
                let metadata = file.metadata()?;
                if metadata.is_dir() {
                    directories.push(child_relative.clone());
                    pending.push(child_relative);
                } else if metadata.is_file() {
                    require_single_link(&metadata)?;
                    let descriptor = store.ingest_file(&mut file, ArtifactKind::Output)?;
                    entries.push(DirectoryEntry {
                        path: child_relative,
                        digest: descriptor.digest,
                        size: descriptor.size,
                        executable: metadata.permissions().mode() & 0o111 != 0,
                    });
                } else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "directory outputs may contain only files and directories",
                    ));
                }
            }
        }
        entries.sort_by(|a, b| a.path.cmp(&b.path));
        directories.sort();
        let manifest = DirectoryManifest {
            version: 1,
            entries,
            directories,
        };
        let bytes = serde_json::to_vec(&manifest).map_err(io::Error::other)?;
        if bytes.len() > 16 * 1024 * 1024 {
            return Err(io::Error::other("directory manifest exceeds size limit"));
        }
        store.ingest_bytes(&bytes, ArtifactKind::DirectoryManifest)
    }
}

fn directory_names(file: File) -> io::Result<Vec<std::ffi::OsString>> {
    let fd = file.into_raw_fd();
    // SAFETY: fdopendir takes ownership of a valid descriptor on success.
    let dir = unsafe { libc::fdopendir(fd) };
    if dir.is_null() {
        let error = io::Error::last_os_error();
        // SAFETY: the descriptor is still owned by the caller after failure.
        unsafe { libc::close(fd) };
        return Err(error);
    }
    struct Directory(*mut libc::DIR);
    impl Drop for Directory {
        fn drop(&mut self) {
            // SAFETY: this guard owns the open directory stream.
            unsafe { libc::closedir(self.0) };
        }
    }
    let dir = Directory(dir);
    let mut names = Vec::new();
    loop {
        // SAFETY: errno is thread local and dir is an owned, open directory stream.
        let name = unsafe {
            #[cfg(target_os = "macos")]
            let errno = libc::__error();
            #[cfg(target_os = "linux")]
            let errno = libc::__errno_location();
            *errno = 0;
            let entry = libc::readdir(dir.0);
            if entry.is_null() {
                if *errno != 0 {
                    return Err(io::Error::last_os_error());
                }
                break;
            }
            // POSIX guarantees a terminated name valid until the next readdir.
            CStr::from_ptr((*entry).d_name.as_ptr())
        };
        if !matches!(name.to_bytes(), b"." | b"..") {
            if names.len() == 100_000 {
                return Err(io::Error::other("directory output exceeds entry limit"));
            }
            names.push(OsStr::from_bytes(name.to_bytes()).to_owned());
        }
    }
    Ok(names)
}

impl Drop for StagingArea {
    fn drop(&mut self) {
        self.pins.clear();
        let _ = fs::remove_dir_all(&self.root);
    }
}

pub fn validate_relative(path: &Path) -> io::Result<()> {
    if path.as_os_str().is_empty() || path.as_os_str().len() > 4096 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "artifact path is empty or too long",
        ));
    }
    let valid = !path.as_os_str().as_bytes().contains(&0)
        && path
            .as_os_str()
            .as_bytes()
            .split(|byte| *byte == b'/')
            .all(|part| !part.is_empty() && part != b"." && part != b"..")
        && path.components().all(|component| match component {
            Component::Normal(name) => !name.is_empty() && name.len() <= 255,
            _ => false,
        });
    if !valid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "artifact path must be relative and may not contain . or ..",
        ));
    }
    Ok(())
}

fn open_relative(root: &File, relative: &Path) -> io::Result<File> {
    let mut current = root.try_clone()?;
    let mut components = relative.components().peekable();
    while let Some(component) = components.next() {
        let Component::Normal(name) = component else {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "unsafe output path",
            ));
        };
        let name = CString::new(name.as_bytes())?;
        let directory = if components.peek().is_some() {
            libc::O_DIRECTORY
        } else {
            0
        };
        // SAFETY: the directory descriptor and terminated name remain valid for openat.
        let fd = unsafe {
            libc::openat(
                current.as_raw_fd(),
                name.as_ptr(),
                libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC | directory,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: openat returned a fresh descriptor owned by this function.
        current = unsafe { File::from_raw_fd(fd) };
    }
    Ok(current)
}

fn require_single_link(metadata: &fs::Metadata) -> io::Result<()> {
    if metadata.nlink() != 1 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "output must not be hard-linked",
        ));
    }
    Ok(())
}

fn set_mode(path: &Path, executable: bool) -> io::Result<()> {
    fs::set_permissions(
        path,
        fs::Permissions::from_mode(if executable { 0o500 } else { 0o400 }),
    )
}

fn read_small(store: &Store, digest: Digest, maximum: usize) -> io::Result<Vec<u8>> {
    let descriptor = store
        .descriptor(digest)
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "artifact does not exist"))?;
    if descriptor.size > maximum as u64 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "manifest exceeds size limit",
        ));
    }
    let mut bytes = Vec::with_capacity(descriptor.size as usize);
    for chunk in store.read_chunks(digest, 0, 128 * 1024, crate::Compression::None)? {
        bytes.extend_from_slice(&chunk?.1);
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stages_inputs_and_collects_files_and_directories() {
        let directory = TestDirectory::new();
        let store = Store::open(directory.0.join("cache"), None).unwrap();
        let input = store.ingest_bytes(b"input", ArtifactKind::Input).unwrap();
        let mut staging = StagingArea::create(store.clone(), "job-1").unwrap();
        staging
            .stage(&InputSpec {
                digest: input.digest,
                target: "data/input.dat".into(),
                executable: false,
                directory: false,
            })
            .unwrap();
        assert_eq!(
            fs::read(staging.path().join("data/input.dat")).unwrap(),
            b"input"
        );

        fs::write(staging.path().join("answer.txt"), b"answer").unwrap();
        let output = staging
            .collect(&OutputSpec {
                path: "answer.txt".into(),
                kind: ArtifactKind::Output,
            })
            .unwrap();
        assert_eq!(output.size, 6);

        fs::create_dir(staging.path().join("results")).unwrap();
        fs::write(staging.path().join("results/part"), b"part").unwrap();
        let manifest = staging
            .collect(&OutputSpec {
                path: "results".into(),
                kind: ArtifactKind::Output,
            })
            .unwrap();
        assert_eq!(manifest.kind, ArtifactKind::DirectoryManifest);
    }

    #[test]
    fn rejects_traversal_and_symlink_outputs() {
        let directory = TestDirectory::new();
        let store = Store::open(directory.0.join("cache"), None).unwrap();
        let descriptor = store.ingest_bytes(b"x", ArtifactKind::Input).unwrap();
        let mut staging = StagingArea::create(store, "job-2").unwrap();
        assert!(
            staging
                .stage(&InputSpec {
                    digest: descriptor.digest,
                    target: "../escape".into(),
                    executable: false,
                    directory: false,
                })
                .is_err()
        );
        std::os::unix::fs::symlink("/etc/passwd", staging.path().join("link")).unwrap();
        assert!(
            staging
                .collect(&OutputSpec {
                    path: "link".into(),
                    kind: ArtifactKind::Output,
                })
                .is_err()
        );
        let sibling = directory.0.join("outside");
        fs::write(&sibling, b"outside").unwrap();
        fs::hard_link(sibling, staging.path().join("hard-link")).unwrap();
        assert!(
            staging
                .collect(&OutputSpec {
                    path: "hard-link".into(),
                    kind: ArtifactKind::Output,
                })
                .is_err()
        );
    }

    struct TestDirectory(PathBuf);

    impl TestDirectory {
        fn new() -> Self {
            let id = WORK_ID.fetch_add(1, Ordering::Relaxed);
            let path =
                std::env::temp_dir().join(format!("mesh-staging-{}-{id}", std::process::id()));
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TestDirectory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
}
