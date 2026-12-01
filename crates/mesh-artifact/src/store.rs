use std::{
    collections::BTreeMap,
    fmt,
    fs::{self, File, OpenOptions},
    io::{self, Read, Seek, SeekFrom, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    str::FromStr,
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, SystemTime},
};

use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

const IO_BUFFER: usize = 128 * 1024;
const PARTIAL_RETENTION: Duration = Duration::from_secs(24 * 60 * 60);
#[cfg(test)]
static TEST_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

#[derive(Clone, Copy, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Digest([u8; 32]);

impl Digest {
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub fn hash_reader(mut reader: impl Read) -> io::Result<(Self, u64)> {
        let mut hasher = Sha256::new();
        let mut size = 0u64;
        let mut buffer = vec![0; IO_BUFFER];
        loop {
            let count = reader.read(&mut buffer)?;
            if count == 0 {
                break;
            }
            hasher.update(&buffer[..count]);
            size = size
                .checked_add(count as u64)
                .ok_or_else(|| io::Error::other("artifact size overflow"))?;
        }
        Ok((Self(hasher.finalize().into()), size))
    }
}

impl fmt::Display for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "sha256:{}", hex::encode(self.0))
    }
}

impl fmt::Debug for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl FromStr for Digest {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let hex = value
            .strip_prefix("sha256:")
            .ok_or_else(|| "artifact digest must start with sha256:".to_owned())?;
        let bytes = hex::decode(hex).map_err(|_| "artifact digest is not hexadecimal")?;
        let bytes: [u8; 32] = bytes
            .try_into()
            .map_err(|_| "artifact digest must contain 32 bytes")?;
        Ok(Self(bytes))
    }
}

impl TryFrom<String> for Digest {
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        value.parse()
    }
}

impl From<Digest> for String {
    fn from(digest: Digest) -> Self {
        digest.to_string()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ArtifactKind {
    Input,
    Output,
    DirectoryManifest,
    Executable,
    WorkflowMetadata,
    Checkpoint,
    TaskResultManifest,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Compression {
    #[default]
    None,
    /// Byte-run encoding. Intended for highly repetitive scientific arrays and
    /// kept deliberately simple so the core store has no native codec dependency.
    Rle,
}

impl Compression {
    pub fn encode(self, bytes: &[u8]) -> Vec<u8> {
        match self {
            Self::None => bytes.to_vec(),
            Self::Rle => {
                let mut encoded = Vec::with_capacity(bytes.len());
                let mut index = 0;
                while index < bytes.len() {
                    let value = bytes[index];
                    let mut count = 1usize;
                    while index + count < bytes.len()
                        && bytes[index + count] == value
                        && count < u16::MAX as usize
                    {
                        count += 1;
                    }
                    encoded.extend_from_slice(&(count as u16).to_be_bytes());
                    encoded.push(value);
                    index += count;
                }
                encoded
            }
        }
    }

    pub fn decode(self, bytes: &[u8], maximum: usize) -> io::Result<Vec<u8>> {
        match self {
            Self::None => {
                if bytes.len() > maximum {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "decoded chunk exceeds limit",
                    ));
                }
                Ok(bytes.to_vec())
            }
            Self::Rle => {
                if !bytes.len().is_multiple_of(3) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid RLE chunk length",
                    ));
                }
                let mut decoded = Vec::new();
                for run in bytes.as_chunks::<3>().0 {
                    let count = u16::from_be_bytes([run[0], run[1]]) as usize;
                    if count == 0 || decoded.len().saturating_add(count) > maximum {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "invalid or oversized RLE run",
                        ));
                    }
                    decoded.resize(decoded.len() + count, run[2]);
                }
                Ok(decoded)
            }
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Descriptor {
    pub digest: Digest,
    pub size: u64,
    pub kind: ArtifactKind,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct Metrics {
    pub bytes_read: u64,
    pub bytes_written: u64,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub evictions: u64,
    pub integrity_failures: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct Inventory {
    pub capacity_bytes: Option<u64>,
    pub used_bytes: u64,
    pub pinned_bytes: u64,
    pub artifacts: Vec<Descriptor>,
    pub metrics: Metrics,
}

#[derive(Clone)]
pub struct Store {
    inner: Arc<Inner>,
}

struct Inner {
    root: PathBuf,
    capacity: Option<u64>,
    durable: bool,
    state: Mutex<State>,
    _ownership: FileLock,
}

#[derive(Default)]
struct State {
    entries: BTreeMap<Digest, Entry>,
    partial_sizes: BTreeMap<Digest, u64>,
    clock: u64,
    metrics: Metrics,
}

#[derive(Clone)]
struct Entry {
    descriptor: Descriptor,
    last_access: u64,
    pins: u64,
}

impl Store {
    pub fn open(root: impl Into<PathBuf>, capacity: Option<u64>) -> io::Result<Self> {
        Self::open_inner(root.into(), capacity, false)
    }

    /// A bounded authoritative store never evicts published artifacts.
    pub fn open_durable(root: impl Into<PathBuf>, quota: u64) -> io::Result<Self> {
        if quota == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "artifact quota must be positive",
            ));
        }
        Self::open_inner(root.into(), Some(quota), true)
    }

    fn open_inner(root: PathBuf, capacity: Option<u64>, durable: bool) -> io::Result<Self> {
        fs::create_dir_all(root.join("objects"))?;
        fs::create_dir_all(root.join("partial"))?;
        fs::create_dir_all(root.join("work"))?;
        let root = root.canonicalize()?;
        sync_directory(&root)?;
        if let Some(parent) = root.parent() {
            sync_directory(parent)?;
        }
        let ownership = FileLock::acquire(&root.join(".owner"), libc::LOCK_EX | libc::LOCK_NB)?;
        let store = Self {
            inner: Arc::new(Inner {
                root,
                capacity,
                durable,
                state: Mutex::new(State::default()),
                _ownership: ownership,
            }),
        };
        store.scan()?;
        if capacity.is_some() {
            for entry in fs::read_dir(store.root().join("partial"))? {
                let entry = entry?;
                if let Some(digest) = partial_digest(&entry)? {
                    store
                        .state()
                        .partial_sizes
                        .insert(digest, entry.metadata()?.len());
                }
            }
        }
        store.collect_garbage()?;
        Ok(store)
    }

    pub fn root(&self) -> &Path {
        &self.inner.root
    }

    pub fn contains(&self, digest: Digest) -> bool {
        let mut state = self.state();
        let hit = state.entries.contains_key(&digest);
        if hit {
            state.metrics.cache_hits = state.metrics.cache_hits.saturating_add(1);
            Self::touch(&mut state, digest);
        } else {
            state.metrics.cache_misses = state.metrics.cache_misses.saturating_add(1);
        }
        hit
    }

    /// Returns durable bytes from an interrupted upload. The caller must still
    /// provide and verify the complete descriptor when resuming.
    pub fn partial_offset(&self, digest: Digest) -> io::Result<u64> {
        match fs::metadata(self.partial_path(digest)) {
            Ok(metadata) => Ok(metadata.len()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(0),
            Err(error) => Err(error),
        }
    }

    pub fn descriptor(&self, digest: Digest) -> Option<Descriptor> {
        let mut state = self.state();
        let result = state
            .entries
            .get(&digest)
            .map(|entry| entry.descriptor.clone());
        if result.is_some() {
            state.metrics.cache_hits = state.metrics.cache_hits.saturating_add(1);
            Self::touch(&mut state, digest);
        } else {
            state.metrics.cache_misses = state.metrics.cache_misses.saturating_add(1);
        }
        result
    }

    /// Recheck an immutable object's bytes, including objects loaded after restart.
    pub fn verify(&self, digest: Digest, size: u64) -> io::Result<()> {
        let _pin = self.pin(digest)?;
        let (actual, actual_size) = Digest::hash_reader(File::open(self.object_path(digest))?)?;
        if (actual, actual_size) != (digest, size) {
            let mut state = self.state();
            state.metrics.integrity_failures = state.metrics.integrity_failures.saturating_add(1);
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "artifact content does not match its digest",
            ));
        }
        Ok(())
    }

    pub fn ingest(&self, path: &Path, kind: ArtifactKind) -> io::Result<Descriptor> {
        let mut source = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)?;
        self.ingest_file(&mut source, kind)
    }

    pub(crate) fn ingest_file(
        &self,
        source: &mut File,
        kind: ArtifactKind,
    ) -> io::Result<Descriptor> {
        if !source.metadata()?.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "artifact source must be a regular file",
            ));
        }
        let (digest, size) = Digest::hash_reader(&mut *source)?;
        let descriptor = Descriptor { digest, size, kind };
        let mut writer = self.begin(descriptor.clone())?;
        let mut buffer = vec![0; IO_BUFFER];
        source.seek(SeekFrom::Start(writer.offset()))?;
        loop {
            let count = source.read(&mut buffer)?;
            if count == 0 {
                break;
            }
            writer.write_chunk(writer.offset(), &buffer[..count], Compression::None)?;
        }
        writer.finish()
    }

    pub fn ingest_bytes(&self, bytes: &[u8], kind: ArtifactKind) -> io::Result<Descriptor> {
        let (digest, size) = Digest::hash_reader(bytes)?;
        let descriptor = Descriptor { digest, size, kind };
        let mut writer = self.begin(descriptor)?;
        for chunk in bytes[writer.offset() as usize..].chunks(IO_BUFFER) {
            writer.write_chunk(writer.offset(), chunk, Compression::None)?;
        }
        writer.finish()
    }

    pub fn begin(&self, expected: Descriptor) -> io::Result<ResumableWriter> {
        if self
            .inner
            .capacity
            .is_some_and(|capacity| expected.size > capacity)
        {
            return Err(io::Error::other(
                "artifact exceeds the configured cache capacity",
            ));
        }
        if let Some(existing) = self.descriptor(expected.digest) {
            if existing.size != expected.size {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "digest already exists with a different size",
                ));
            }
            return Ok(ResumableWriter {
                store: self.clone(),
                expected: existing,
                file: None,
                offset: expected.size,
                lock: None,
            });
        }
        if self.inner.durable {
            let mut state = self.state();
            if !state.partial_sizes.contains_key(&expected.digest)
                && (state
                    .entries
                    .len()
                    .saturating_add(state.partial_sizes.len())
                    >= 100_000
                    || state.partial_sizes.len() >= 1024)
            {
                return Err(io::Error::new(
                    io::ErrorKind::StorageFull,
                    "artifact object or partial count quota exhausted",
                ));
            }
            state.partial_sizes.entry(expected.digest).or_insert(0);
        }
        let lock = FileLock::exclusive(&self.lock_path(expected.digest))?;
        if let Some(existing) = self.descriptor(expected.digest) {
            if existing.size != expected.size {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "digest already exists with a different size",
                ));
            }
            return Ok(ResumableWriter {
                store: self.clone(),
                expected: existing,
                file: None,
                offset: expected.size,
                lock: Some(lock),
            });
        }
        let path = self.partial_path(expected.digest);
        let existed = path.exists();
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(&path)?;
        if !existed {
            sync_directory(path.parent().expect("partial directory"))?;
        }
        let mut offset = file.metadata()?.len();
        if offset > expected.size {
            file.set_len(0)?;
            self.state().partial_sizes.remove(&expected.digest);
            offset = 0;
        }
        file.seek(SeekFrom::Start(offset))?;
        if self.inner.durable {
            self.state().partial_sizes.insert(expected.digest, offset);
        }
        Ok(ResumableWriter {
            store: self.clone(),
            expected,
            file: Some(file),
            offset,
            lock: Some(lock),
        })
    }

    pub fn read_chunks(
        &self,
        digest: Digest,
        offset: u64,
        chunk_size: usize,
        compression: Compression,
    ) -> io::Result<ReadChunks> {
        if chunk_size == 0 || chunk_size > 8 * 1024 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "chunk size must be between 1 byte and 8 MiB",
            ));
        }
        let _pin = self.pin(digest)?;
        let descriptor = self
            .descriptor(digest)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "artifact does not exist"))?;
        if offset > descriptor.size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "read offset exceeds artifact size",
            ));
        }
        let mut file = File::open(self.object_path(digest))?;
        file.seek(SeekFrom::Start(offset))?;
        Ok(ReadChunks {
            store: self.clone(),
            descriptor,
            file,
            offset,
            chunk_size,
            compression,
        })
    }

    pub fn materialize(&self, digest: Digest, destination: &Path) -> io::Result<()> {
        let _pin = self.pin(digest)?;
        let descriptor = self
            .descriptor(digest)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "artifact does not exist"))?;
        if let Some(parent) = destination.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut temporary = tempfile::NamedTempFile::new_in(
            destination.parent().unwrap_or_else(|| Path::new(".")),
        )?;
        let source = self.object_path(digest);
        // Copy so task-specific execute/read permissions never mutate the
        // cache object through hard-link metadata sharing.
        copy_streaming(&source, temporary.as_file_mut(), &descriptor)?;
        temporary
            .persist_noclobber(destination)
            .map_err(|error| error.error)?;
        let mut state = self.state();
        state.metrics.bytes_read = state.metrics.bytes_read.saturating_add(descriptor.size);
        Ok(())
    }

    pub fn pin(&self, digest: Digest) -> io::Result<Pin> {
        let mut state = self.state();
        let entry = state
            .entries
            .get_mut(&digest)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "artifact does not exist"))?;
        entry.pins = entry.pins.saturating_add(1);
        Ok(Pin {
            store: self.clone(),
            digest,
        })
    }

    pub fn inventory(&self) -> Inventory {
        self.inventory_limit(usize::MAX)
    }

    pub fn metrics(&self) -> Metrics {
        self.state().metrics.clone()
    }

    pub fn inventory_limit(&self, limit: usize) -> Inventory {
        let state = self.state();
        let mut entries: Vec<_> = state.entries.values().collect();
        if limit < entries.len() {
            let by_access =
                |entry: &&Entry| std::cmp::Reverse((entry.last_access, entry.descriptor.digest));
            entries.select_nth_unstable_by_key(limit, by_access);
            entries.truncate(limit);
            entries.sort_unstable_by_key(by_access);
        }
        Inventory {
            capacity_bytes: self.inner.capacity,
            used_bytes: state
                .entries
                .values()
                .map(|entry| entry.descriptor.size)
                .sum(),
            pinned_bytes: state
                .entries
                .values()
                .filter(|entry| entry.pins > 0)
                .map(|entry| entry.descriptor.size)
                .sum(),
            artifacts: entries
                .into_iter()
                .map(|entry| entry.descriptor.clone())
                .collect(),
            metrics: state.metrics.clone(),
        }
    }

    pub fn collect_garbage(&self) -> io::Result<()> {
        self.evict_to_fit(&mut self.state(), 0)?;
        let now = SystemTime::now();
        for entry in fs::read_dir(self.root().join("partial"))? {
            let entry = entry?;
            let path = entry.path();
            let Some(digest) = partial_digest(&entry)? else {
                continue;
            };
            let expired = || {
                path.metadata()
                    .and_then(|meta| meta.modified())
                    .is_ok_and(|modified| {
                        now.duration_since(modified)
                            .is_ok_and(|age| age >= PARTIAL_RETENTION)
                    })
            };
            if !expired() {
                continue;
            }
            let _lock =
                match FileLock::acquire(&self.lock_path(digest), libc::LOCK_EX | libc::LOCK_NB) {
                    Ok(lock) => lock,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
                    Err(error) => return Err(error),
                };
            if expired() {
                fs::remove_file(path)?;
                self.state().partial_sizes.remove(&digest);
            }
        }
        Ok(())
    }

    fn evict_to_fit(&self, state: &mut State, incoming: u64) -> io::Result<()> {
        let Some(capacity) = self.inner.capacity else {
            return Ok(());
        };
        let mut used = state
            .entries
            .values()
            .map(|entry| entry.descriptor.size)
            .sum::<u64>();
        if self.inner.durable {
            if used.saturating_add(incoming) > capacity {
                return Err(io::Error::new(
                    io::ErrorKind::StorageFull,
                    "durable artifact quota exhausted; published objects are never evicted",
                ));
            }
            return Ok(());
        }
        let pinned = state
            .entries
            .values()
            .filter(|entry| entry.pins > 0)
            .map(|entry| entry.descriptor.size)
            .sum::<u64>();
        if pinned.saturating_add(incoming) > capacity {
            return Err(io::Error::other(
                "cache capacity is exceeded by pinned artifacts",
            ));
        }
        while used.saturating_add(incoming) > capacity {
            let digest = state
                .entries
                .iter()
                .filter(|(_, entry)| entry.pins == 0)
                .min_by_key(|(digest, entry)| (entry.last_access, **digest))
                .map(|(digest, _)| *digest)
                .ok_or_else(|| {
                    io::Error::other("cache capacity is exceeded by pinned artifacts")
                })?;
            fs::remove_file(self.object_path(digest))?;
            let _ = fs::remove_file(self.metadata_path(digest));
            used -= state
                .entries
                .remove(&digest)
                .expect("selected entry")
                .descriptor
                .size;
            state.metrics.evictions = state.metrics.evictions.saturating_add(1);
        }
        Ok(())
    }

    fn commit(&self, descriptor: Descriptor, partial: &Path, pin: bool) -> io::Result<Descriptor> {
        let mut state = self.state();
        self.evict_to_fit(&mut state, descriptor.size)?;
        let object = self.object_path(descriptor.digest);
        let parent = object.parent().expect("object parent");
        match fs::create_dir(parent) {
            Ok(()) => sync_directory(parent.parent().expect("object root"))?,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
        fs::rename(partial, &object)?;
        state.partial_sizes.remove(&descriptor.digest);
        sync_directory(parent)?;
        let metadata = serde_json::to_vec(&descriptor).map_err(io::Error::other)?;
        atomic_bytes(&self.metadata_path(descriptor.digest), &metadata)?;
        state.clock = state.clock.saturating_add(1);
        let access = state.clock;
        state.metrics.bytes_written = state.metrics.bytes_written.saturating_add(descriptor.size);
        state.entries.insert(
            descriptor.digest,
            Entry {
                descriptor: descriptor.clone(),
                last_access: access,
                pins: u64::from(pin),
            },
        );
        Ok(descriptor)
    }

    fn scan(&self) -> io::Result<()> {
        let objects = self.inner.root.join("objects");
        for prefix in fs::read_dir(objects)? {
            let prefix = prefix?;
            if !prefix.file_type()?.is_dir() {
                continue;
            }
            for entry in fs::read_dir(prefix.path())? {
                let entry = entry?;
                if !entry.file_type()?.is_file() {
                    continue;
                }
                let path = entry.path();
                if path
                    .extension()
                    .is_some_and(|extension| extension == "json")
                {
                    continue;
                }
                let name = entry.file_name();
                let Some(name) = name.to_str() else { continue };
                let Ok(digest) = format!("sha256:{name}").parse() else {
                    continue;
                };
                let metadata_path = self.metadata_path(digest);
                let descriptor = fs::read(metadata_path)
                    .ok()
                    .and_then(|bytes| serde_json::from_slice::<Descriptor>(&bytes).ok())
                    .filter(|descriptor| {
                        descriptor.digest == digest
                            && entry
                                .metadata()
                                .is_ok_and(|meta| meta.len() == descriptor.size)
                    });
                if let Some(descriptor) = descriptor {
                    let mut state = self.state();
                    state.clock = state.clock.saturating_add(1);
                    let access = state.clock;
                    state.entries.insert(
                        digest,
                        Entry {
                            descriptor,
                            last_access: access,
                            pins: 0,
                        },
                    );
                }
            }
        }
        Ok(())
    }

    fn touch(state: &mut State, digest: Digest) {
        state.clock = state.clock.saturating_add(1);
        let clock = state.clock;
        if let Some(entry) = state.entries.get_mut(&digest) {
            entry.last_access = clock;
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn object_path(&self, digest: Digest) -> PathBuf {
        let hex = hex::encode(digest.0);
        self.inner.root.join("objects").join(&hex[..2]).join(hex)
    }

    fn metadata_path(&self, digest: Digest) -> PathBuf {
        self.object_path(digest).with_extension("json")
    }

    fn partial_path(&self, digest: Digest) -> PathBuf {
        self.inner
            .root
            .join("partial")
            .join(format!("{}.part", hex::encode(digest.0)))
    }

    fn lock_path(&self, digest: Digest) -> PathBuf {
        self.inner
            .root
            .join("partial")
            .join(format!("{}.lock", hex::encode(digest.0)))
    }
}

pub struct ResumableWriter {
    store: Store,
    expected: Descriptor,
    file: Option<File>,
    offset: u64,
    lock: Option<FileLock>,
}

impl ResumableWriter {
    pub fn is_complete(&self) -> bool {
        self.file.is_none()
    }
    pub fn offset(&self) -> u64 {
        self.offset
    }

    pub fn write_chunk(
        &mut self,
        offset: u64,
        bytes: &[u8],
        compression: Compression,
    ) -> io::Result<u64> {
        self.write_chunk_limited(offset, bytes, compression, 8 * 1024 * 1024)
    }

    pub fn write_chunk_limited(
        &mut self,
        offset: u64,
        bytes: &[u8],
        compression: Compression,
        limit: usize,
    ) -> io::Result<u64> {
        if offset != self.offset {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "chunk offset does not match committed offset",
            ));
        }
        let remaining = self.expected.size.saturating_sub(self.offset);
        let maximum = remaining.min(limit.min(8 * 1024 * 1024) as u64) as usize;
        let decoded = compression.decode(bytes, maximum)?;
        if decoded.is_empty() && remaining > 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "empty chunk before end of artifact",
            ));
        }
        let file = self.file.as_mut().ok_or_else(|| {
            io::Error::new(io::ErrorKind::AlreadyExists, "artifact is already complete")
        })?;
        let next = self.offset.saturating_add(decoded.len() as u64);
        if let Some(capacity) = self.store.inner.capacity {
            let mut state = self.store.state();
            let used = state
                .partial_sizes
                .values()
                .copied()
                .fold(0u64, u64::saturating_add);
            let current = state
                .partial_sizes
                .get(&self.expected.digest)
                .copied()
                .unwrap_or(0);
            let committed = if self.store.inner.durable {
                state
                    .entries
                    .values()
                    .map(|e| e.descriptor.size)
                    .fold(0u64, u64::saturating_add)
            } else {
                0
            };
            if used
                .saturating_sub(current)
                .saturating_add(next)
                .saturating_add(committed)
                > capacity
            {
                return Err(io::Error::new(
                    io::ErrorKind::StorageFull,
                    "cache partial transfer budget is exhausted",
                ));
            }
            state.partial_sizes.insert(self.expected.digest, next);
        }
        if let Err(error) = file.write_all(&decoded).and_then(|()| file.sync_data()) {
            if file.set_len(self.offset).is_ok() && self.store.inner.capacity.is_some() {
                self.store
                    .state()
                    .partial_sizes
                    .insert(self.expected.digest, self.offset);
            }
            return Err(error);
        }
        self.offset = next;
        Ok(self.offset)
    }

    pub fn finish(self) -> io::Result<Descriptor> {
        self.finish_inner(false)
    }

    pub fn finish_pinned(self) -> io::Result<Pin> {
        let store = self.store.clone();
        let digest = self.expected.digest;
        if self.is_complete() {
            return store.pin(digest);
        }
        self.finish_inner(true)?;
        Ok(Pin { store, digest })
    }

    fn finish_inner(mut self, pin: bool) -> io::Result<Descriptor> {
        if self.file.is_none() {
            return Ok(self.expected);
        }
        if self.offset != self.expected.size {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "artifact transfer is incomplete",
            ));
        }
        let mut file = self.file.take().expect("checked file");
        file.sync_all()?;
        file.seek(SeekFrom::Start(0))?;
        let (actual, size) = Digest::hash_reader(&mut file)?;
        if actual != self.expected.digest || size != self.expected.size {
            file.set_len(0)?;
            file.sync_data()?;
            let mut state = self.store.state();
            state.partial_sizes.remove(&self.expected.digest);
            state.metrics.integrity_failures = state.metrics.integrity_failures.saturating_add(1);
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "artifact content does not match its digest",
            ));
        }
        drop(file);
        let partial = self.store.partial_path(actual);
        let result = self.store.commit(self.expected.clone(), &partial, pin);
        self.lock.take();
        result
    }
}

pub struct ReadChunks {
    store: Store,
    descriptor: Descriptor,
    file: File,
    offset: u64,
    chunk_size: usize,
    compression: Compression,
}

impl ReadChunks {
    pub fn descriptor(&self) -> &Descriptor {
        &self.descriptor
    }
}

impl Iterator for ReadChunks {
    type Item = io::Result<(u64, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.offset >= self.descriptor.size {
            return None;
        }
        let available = (self.descriptor.size - self.offset).min(self.chunk_size as u64) as usize;
        let mut bytes = vec![0; available];
        match self.file.read(&mut bytes) {
            Ok(0) => Some(Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "artifact ended before its declared size",
            ))),
            Ok(count) => {
                bytes.truncate(count);
                let offset = self.offset;
                self.offset = self.offset.saturating_add(count as u64);
                let encoded = self.compression.encode(&bytes);
                let mut state = self.store.state();
                state.metrics.bytes_read = state.metrics.bytes_read.saturating_add(count as u64);
                Some(Ok((offset, encoded)))
            }
            Err(error) => Some(Err(error)),
        }
    }
}

pub struct Pin {
    store: Store,
    digest: Digest,
}

impl Drop for Pin {
    fn drop(&mut self) {
        if let Some(entry) = self.store.state().entries.get_mut(&self.digest) {
            entry.pins = entry.pins.saturating_sub(1);
        }
    }
}

struct FileLock(File);

impl FileLock {
    fn exclusive(path: &Path) -> io::Result<Self> {
        Self::acquire(path, libc::LOCK_EX)
    }

    fn acquire(path: &Path, operation: libc::c_int) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(path)?;
        use std::os::fd::AsRawFd;
        // SAFETY: `file` owns a valid descriptor for the lifetime of this lock.
        if unsafe { libc::flock(file.as_raw_fd(), operation) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Self(file))
    }
}

impl Drop for FileLock {
    fn drop(&mut self) {
        use std::os::fd::AsRawFd;
        // SAFETY: the descriptor remains valid until after this drop call.
        unsafe { libc::flock(self.0.as_raw_fd(), libc::LOCK_UN) };
    }
}

fn copy_streaming(source: &Path, output: &mut File, expected: &Descriptor) -> io::Result<()> {
    let mut input = File::open(source)?;
    let mut buffer = vec![0; IO_BUFFER];
    let mut hasher = Sha256::new();
    let mut size = 0;
    loop {
        let count = input.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        output.write_all(&buffer[..count])?;
        hasher.update(&buffer[..count]);
        size += count as u64;
    }
    if Digest(hasher.finalize().into()) != expected.digest || size != expected.size {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "cached artifact content does not match its digest",
        ));
    }
    output.sync_all()
}

fn atomic_bytes(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let temporary = path.with_extension(format!("tmp-{}", std::process::id()));
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(&temporary)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(&temporary, path)?;
    sync_directory(path.parent().expect("metadata parent"))
}

fn sync_directory(path: &Path) -> io::Result<()> {
    File::open(path)?.sync_all()
}

fn partial_digest(entry: &fs::DirEntry) -> io::Result<Option<Digest>> {
    let path = entry.path();
    if path
        .extension()
        .is_some_and(|extension| extension == "part")
        && entry.file_type()?.is_file()
    {
        return Ok(path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .and_then(|stem| format!("sha256:{stem}").parse().ok()));
    }
    Ok(None)
}

#[cfg(test)]
fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| duration.as_millis() as u64)
}

#[cfg(test)]
mod tests {
    #[test]
    fn authoritative_quota_counts_partials_and_never_evicts_published_data() {
        let dir = tempfile::tempdir().unwrap();
        let store = super::Store::open_durable(dir.path(), 8).unwrap();
        let first = store
            .ingest_bytes(b"1234", super::ArtifactKind::Input)
            .unwrap();
        let (digest, size) = super::Digest::hash_reader(&b"56789"[..]).unwrap();
        let mut writer = store
            .begin(super::Descriptor {
                digest,
                size,
                kind: super::ArtifactKind::Input,
            })
            .unwrap();
        writer
            .write_chunk(0, b"5678", super::Compression::None)
            .unwrap();
        assert!(
            writer
                .write_chunk(4, b"9", super::Compression::None)
                .is_err()
        );
        drop(writer);
        drop(store);
        let store = super::Store::open_durable(dir.path(), 8).unwrap();
        assert!(store.contains(first.digest));
        assert_eq!(store.partial_offset(digest).unwrap(), 4);
        assert_eq!(store.inventory().metrics.evictions, 0);
        assert!(
            store
                .ingest_bytes(b"abcde", super::ArtifactKind::Input)
                .is_err()
        );
        assert!(store.contains(first.digest));
    }
    use super::*;

    #[test]
    fn interrupted_compressed_transfer_resumes_and_verifies() {
        let directory = TestDirectory::new();
        let store = Store::open(&directory.0, Some(1024)).unwrap();
        let bytes = vec![7; 600];
        let (digest, size) = Digest::hash_reader(bytes.as_slice()).unwrap();
        let descriptor = Descriptor {
            digest,
            size,
            kind: ArtifactKind::Input,
        };
        let mut writer = store.begin(descriptor.clone()).unwrap();
        let first = Compression::Rle.encode(&bytes[..300]);
        writer.write_chunk(0, &first, Compression::Rle).unwrap();
        drop(writer);

        let mut resumed = store.begin(descriptor.clone()).unwrap();
        assert_eq!(resumed.offset(), 300);
        let second = Compression::Rle.encode(&bytes[300..]);
        resumed.write_chunk(300, &second, Compression::Rle).unwrap();
        assert_eq!(resumed.finish().unwrap(), descriptor);
        let chunks: Vec<_> = store
            .read_chunks(digest, 0, 111, Compression::None)
            .unwrap()
            .flat_map(|chunk| chunk.unwrap().1)
            .collect();
        assert_eq!(chunks, bytes);
    }

    #[test]
    fn corruption_is_rejected_and_partial_is_reset() {
        let directory = TestDirectory::new();
        let store = Store::open(&directory.0, None).unwrap();
        let good = b"expected bytes";
        let (digest, size) = Digest::hash_reader(good.as_slice()).unwrap();
        let descriptor = Descriptor {
            digest,
            size,
            kind: ArtifactKind::Checkpoint,
        };
        let mut writer = store.begin(descriptor.clone()).unwrap();
        writer
            .write_chunk(0, b"unexpected byt", Compression::None)
            .unwrap();
        assert_eq!(
            writer.finish().unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(store.begin(descriptor).unwrap().offset(), 0);
        assert_eq!(store.inventory().metrics.integrity_failures, 1);
    }

    #[test]
    fn lru_evicts_unpinned_entries_and_deduplicates() {
        let directory = TestDirectory::new();
        let store = Store::open(&directory.0, Some(6)).unwrap();
        let first = store.ingest_bytes(b"aaa", ArtifactKind::Input).unwrap();
        let pin = store.pin(first.digest).unwrap();
        let second = store.ingest_bytes(b"bbb", ArtifactKind::Input).unwrap();
        assert_eq!(
            store
                .ingest_bytes(b"bbb", ArtifactKind::Output)
                .unwrap()
                .digest,
            second.digest
        );
        let third = store.ingest_bytes(b"ccc", ArtifactKind::Input).unwrap();
        assert!(store.contains(first.digest));
        assert!(!store.contains(second.digest));
        assert!(store.contains(third.digest));
        drop(pin);
        assert_eq!(store.inventory().used_bytes, 6);
    }

    #[test]
    fn concurrent_readers_receive_verified_content() {
        let directory = TestDirectory::new();
        let store = Store::open(&directory.0, None).unwrap();
        let bytes = (0..1_000_000)
            .map(|index| (index % 251) as u8)
            .collect::<Vec<_>>();
        let descriptor = store.ingest_bytes(&bytes, ArtifactKind::Input).unwrap();
        std::thread::scope(|scope| {
            let handles: Vec<_> = (0..8)
                .map(|_| {
                    let store = store.clone();
                    let expected = &bytes;
                    scope.spawn(move || {
                        let actual = store
                            .read_chunks(descriptor.digest, 0, 8191, Compression::None)
                            .unwrap()
                            .flat_map(|chunk| chunk.unwrap().1)
                            .collect::<Vec<_>>();
                        assert_eq!(&actual, expected);
                    })
                })
                .collect();
            for handle in handles {
                handle.join().unwrap();
            }
        });
    }

    #[test]
    fn rejects_an_artifact_larger_than_cache_capacity() {
        let directory = TestDirectory::new();
        let store = Store::open(&directory.0, Some(2)).unwrap();
        let error = store
            .ingest_bytes(b"three", ArtifactKind::Input)
            .unwrap_err();
        assert!(error.to_string().contains("cache capacity"));
        assert_eq!(store.inventory().used_bytes, 0);
    }

    #[test]
    fn interrupted_transfers_share_a_bounded_partial_budget_after_restart() {
        let directory = TestDirectory::new();
        let first_bytes = b"aaaa";
        let second_bytes = b"bbbb";
        let descriptor = |bytes: &[u8]| {
            let (digest, size) = Digest::hash_reader(bytes).unwrap();
            Descriptor {
                digest,
                size,
                kind: ArtifactKind::Input,
            }
        };
        let first = descriptor(first_bytes);
        let second = descriptor(second_bytes);
        let cache = Store::open(&directory.0, Some(5)).unwrap();
        let mut interrupted = cache.begin(first.clone()).unwrap();
        interrupted
            .write_chunk(0, &first_bytes[..3], Compression::None)
            .unwrap();
        drop(interrupted);
        drop(cache);
        let cache = Store::open(&directory.0, Some(5)).unwrap();
        let mut second_writer = cache.begin(second).unwrap();
        assert!(
            second_writer
                .write_chunk(0, second_bytes, Compression::None)
                .unwrap_err()
                .to_string()
                .contains("partial transfer budget")
        );
        drop(second_writer);
        let mut resumed = cache.begin(first).unwrap();
        assert_eq!(resumed.offset(), 3);
        resumed
            .write_chunk(3, &first_bytes[3..], Compression::None)
            .unwrap();
        resumed.finish().unwrap();
    }

    struct TestDirectory(PathBuf);

    impl TestDirectory {
        fn new() -> Self {
            let id = TEST_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "mesh-artifact-{}-{}-{id}",
                std::process::id(),
                unix_time_ms()
            ));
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
