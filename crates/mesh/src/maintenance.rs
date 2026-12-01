//! Offline, lock-protected backups. No maintenance operation is exposed by RPC.
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::Read,
    os::{
        fd::AsRawFd,
        unix::fs::{DirBuilderExt, OpenOptionsExt},
    },
    path::{Path, PathBuf},
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    version: u32,
    schema: u32,
    files: BTreeMap<PathBuf, String>,
}

pub async fn run(args: Vec<String>) -> Result<()> {
    tokio::task::spawn_blocking(move || execute(args)).await?
}
fn execute(args: Vec<String>) -> Result<()> {
    let (command, rest) = args
        .split_first()
        .context("expected maintenance check, backup, or restore")?;
    let mut flags = BTreeMap::new();
    ensure!(rest.len() % 2 == 0, "maintenance options require values");
    for pair in rest.chunks(2) {
        ensure!(
            flags
                .insert(pair[0].as_str(), PathBuf::from(&pair[1]))
                .is_none(),
            "duplicate option"
        );
    }
    let output = flags.remove("--output");
    if command == "restore" {
        let backup = flags
            .remove("--backup")
            .context("restore requires --backup")?;
        ensure!(flags.is_empty(), "unknown restore option");
        restore(
            &backup,
            &output.context("restore requires --output NEW_DIRECTORY")?,
        )?;
    } else {
        ensure!(
            command == "check" || command == "backup",
            "unknown maintenance command"
        );
        let database = flags.remove("--db").unwrap_or_else(|| "mesh.db".into());
        let artifacts = flags
            .remove("--artifact-store")
            .unwrap_or_else(|| "mesh-artifacts".into());
        ensure!(flags.is_empty(), "unknown maintenance option");
        let _database = lock(&database.with_file_name(format!(
                "{}.lock",
                database
                    .file_name()
                    .context("database filename")?
                    .to_string_lossy()
            )))?;
        let _artifacts = lock(&artifacts.join(".owner"))?;
        ensure!(
            database.is_file() && artifacts.join("objects").is_dir(),
            "database and artifact store must exist"
        );
        let conn = rusqlite::Connection::open_with_flags(
            &database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )?;
        let schema = check_database(&conn)?;
        if command == "backup" {
            let output = output.context("backup requires --output NEW_DIRECTORY")?;
            ensure!(!output.exists(), "output already exists");
            let temp = tempfile::Builder::new()
                .prefix(".mesh-backup-")
                .tempdir_in(
                    output
                        .parent()
                        .filter(|p| !p.as_os_str().is_empty())
                        .unwrap_or(Path::new(".")),
                )?;
            conn.backup(
                rusqlite::MAIN_DB,
                temp.path().join("mesh.db"),
                rusqlite::backup::NO_PROGRESS,
            )?;
            copy_tree(
                &artifacts.join("objects"),
                &temp.path().join("artifacts/objects"),
            )?;
            let files = scan(temp.path())?;
            fs::write(
                temp.path().join("backup.json"),
                serde_json::to_vec_pretty(&Manifest {
                    version: 1,
                    schema,
                    files,
                })?,
            )?;
            sync_tree(temp.path())?;
            fs::rename(temp.path(), &output)?;
            File::open(
                output
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or(Path::new(".")),
            )?
            .sync_all()?;
        } else {
            ensure!(output.is_none(), "check does not accept --output");
        }
    }
    println!("maintenance {command} completed");
    Ok(())
}
fn lock(path: &Path) -> Result<File> {
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    ensure!(file.metadata()?.is_file(), "lock is not a regular file");
    // SAFETY: the descriptor is owned by file, which retains the lock until drop.
    ensure!(
        unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0,
        "runtime must be stopped: {}",
        std::io::Error::last_os_error()
    );
    Ok(file)
}
fn check_database(conn: &rusqlite::Connection) -> Result<u32> {
    let integrity: String = conn.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
    ensure!(integrity == "ok", "SQLite integrity check failed");
    let version: u32 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
    ensure!(
        (1..=5).contains(&version),
        "unsupported database schema {version}"
    );
    Ok(version)
}
fn copy_tree(source: &Path, destination: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(source)?;
    if metadata.is_dir() {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(destination)?;
        for entry in fs::read_dir(source)? {
            let entry = entry?;
            copy_tree(&entry.path(), &destination.join(entry.file_name()))?;
        }
    } else if metadata.is_file() {
        let mut input = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(source)?;
        ensure!(
            input.metadata()?.is_file(),
            "backup contains a nonregular file"
        );
        let mut output = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(destination)?;
        std::io::copy(&mut input, &mut output)?;
        output.sync_all()?;
    } else {
        bail!("backup refuses symlinks and special files");
    }
    Ok(())
}
fn scan(root: &Path) -> Result<BTreeMap<PathBuf, String>> {
    fn visit(
        root: &Path,
        path: &Path,
        result: &mut BTreeMap<PathBuf, String>,
        remaining: &mut usize,
        depth: usize,
    ) -> Result<()> {
        ensure!(depth <= 64, "backup directory depth exceeded");
        for entry in fs::read_dir(path)? {
            ensure!(*remaining > 0, "backup entry count exceeded");
            *remaining -= 1;
            let entry = entry?;
            let path = entry.path();
            let metadata = fs::symlink_metadata(&path)?;
            if metadata.is_dir() {
                visit(root, &path, result, remaining, depth + 1)?;
            } else if metadata.is_file() {
                let relative = path.strip_prefix(root)?.to_owned();
                if relative == Path::new("backup.json") {
                    continue;
                }
                mesh_artifact::validate_relative(&relative)?;
                ensure!(
                    relative == Path::new("mesh.db") || relative.starts_with("artifacts/objects"),
                    "unexpected backup path"
                );
                let (digest, _) = mesh_artifact::Digest::hash_reader(File::open(&path)?)?;
                result.insert(relative, digest.to_string());
                ensure!(result.len() <= 200_001, "backup file count exceeded");
            } else {
                bail!("backup contains symlinks or special files");
            }
        }
        Ok(())
    }
    let mut files = BTreeMap::new();
    visit(root, root, &mut files, &mut 400_000, 0)?;
    Ok(files)
}
fn restore(backup: &Path, output: &Path) -> Result<()> {
    ensure!(!output.exists(), "restore output already exists");
    let file = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(backup.join("backup.json"))?;
    ensure!(
        file.metadata()?.is_file(),
        "backup manifest must be a regular file"
    );
    let mut bytes = Vec::new();
    file.take(32 * 1024 * 1024 + 1).read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= 32 * 1024 * 1024, "backup manifest too large");
    let manifest: Manifest = serde_json::from_slice(&bytes)?;
    ensure!(
        manifest.version == 1 && manifest.files.contains_key(Path::new("mesh.db")),
        "unsupported or incomplete backup"
    );
    for path in manifest.files.keys() {
        mesh_artifact::validate_relative(path)?;
    }
    ensure!(
        scan(backup)? == manifest.files,
        "backup file inventory or digest mismatch"
    );
    let temp = tempfile::Builder::new()
        .prefix(".mesh-restore-")
        .tempdir_in(
            output
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new(".")),
        )?;
    copy_tree(backup, &temp.path().join("restored"))?;
    let restored = temp.path().join("restored");
    ensure!(
        scan(&restored)? == manifest.files,
        "copied backup digest mismatch"
    );
    let conn = rusqlite::Connection::open_with_flags(
        restored.join("mesh.db"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    ensure!(
        check_database(&conn)? == manifest.schema,
        "backup schema mismatch"
    );
    drop(conn);
    fs::remove_file(restored.join("backup.json"))?;
    sync_tree(&restored)?;
    fs::rename(restored, output)?;
    File::open(
        output
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new(".")),
    )?
    .sync_all()?;
    Ok(())
}
fn sync_tree(path: &Path) -> Result<()> {
    if path.is_dir() {
        for entry in fs::read_dir(path)? {
            sync_tree(&entry?.path())?;
        }
    }
    File::open(path)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn backup_restores_state_rejects_tampering_and_requires_stopped_runtime() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("mesh.db");
        let artifacts = dir.path().join("artifacts");
        let backup = dir.path().join("backup");
        let restored = dir.path().join("restored");
        let store = crate::store::Store::open(&db).unwrap();
        let artifact = mesh_artifact::Store::open(&artifacts, None).unwrap();
        artifact
            .ingest_bytes(b"data", mesh_artifact::ArtifactKind::Input)
            .unwrap();
        let args = vec![
            "backup".into(),
            "--db".into(),
            db.to_str().unwrap().into(),
            "--artifact-store".into(),
            artifacts.to_str().unwrap().into(),
            "--output".into(),
            backup.to_str().unwrap().into(),
        ];
        assert!(execute(args.clone()).is_err());
        drop(store);
        drop(artifact);
        execute(args).unwrap();
        restore(&backup, &restored).unwrap();
        crate::store::Store::open(&restored.join("mesh.db")).unwrap();
        assert!(restore(&backup, &restored).is_err());
        fs::write(backup.join("mesh.db"), b"tamper").unwrap();
        assert!(restore(&backup, &dir.path().join("bad")).is_err());
    }
    #[test]
    fn rejects_links_and_malicious_manifest_paths() {
        let dir = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink("/etc/passwd", dir.path().join("link")).unwrap();
        assert!(scan(dir.path()).is_err());
        assert!(mesh_artifact::validate_relative(Path::new("../../escape")).is_err());
    }
}
