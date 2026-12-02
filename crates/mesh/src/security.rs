//! Admission for one trusted pool. Roles do not create tenant isolation.
#![allow(clippy::result_large_err)]

use crate::Token;
use anyhow::{Result, ensure};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs,
    io::Read,
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, RwLock},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use subtle::ConstantTimeEq;
use tonic::{Code, Request, Status};

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Admin,
    Submitter,
    Observer,
    Worker,
}

#[derive(Clone, Copy)]
pub enum Permission {
    Connect,
    Read,
    Submit,
    Admin,
    Worker,
    ArtifactRead,
    ArtifactWrite,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Principal {
    pub id: String,
    pub role: Role,
    /// SHA-256 of the lowercase, 64-character bearer token, not decoded bytes.
    pub token_sha256: Vec<String>,
    pub expires_at: u64,
    #[serde(default)]
    pub worker_id: Option<String>,
    /// Exact executable names. ["*"] explicitly grants arbitrary native code.
    #[serde(default)]
    pub native_commands: Vec<String>,
}

impl Principal {
    pub fn execution(&self, task: &mesh_protocol::v1::Task) -> Result<(), Status> {
        let allowed = |argv: &[String]| {
            argv.first().is_some_and(|command| {
                self.native_commands
                    .iter()
                    .any(|allowed| allowed == "*" || allowed == command)
            })
        };
        if !allowed(&task.argv)
            || task
                .checkpoint
                .as_ref()
                .is_some_and(|c| !allowed(&c.resume_argv))
        {
            return Err(Status::permission_denied(
                "native execution permission required for command and resume command",
            ));
        }
        Ok(())
    }
    pub fn worker(&self, key: &[u8]) -> Result<(), Status> {
        if self
            .worker_id
            .as_ref()
            .is_some_and(|id| id != &crate::worker_id(key))
        {
            return Err(Status::permission_denied(
                "credential is enrolled for a different worker",
            ));
        }
        Ok(())
    }
    fn permits(&self, permission: Permission) -> bool {
        match permission {
            Permission::Connect => true,
            Permission::Read | Permission::ArtifactRead => self.role != Role::Worker,
            Permission::Submit => matches!(self.role, Role::Admin | Role::Submitter),
            Permission::Admin => self.role == Role::Admin,
            Permission::Worker => self.role == Role::Worker,
            Permission::ArtifactWrite => self.role != Role::Observer,
        }
    }
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub version: u32,
    pub principals: Vec<Principal>,
}
impl Policy {
    pub fn read(path: &Path) -> Result<Self> {
        // Do not follow a final symlink or accept credentials readable by other users.
        let file = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)?;
        let metadata = file.metadata()?;
        // SAFETY: geteuid has no preconditions.
        ensure!(
            metadata.is_file()
                && metadata.mode() & 0o077 == 0
                && metadata.uid() == unsafe { libc::geteuid() },
            "security policy must be an owner-only regular file owned by this account"
        );
        let mut bytes = Vec::new();
        file.take(1024 * 1024 + 1).read_to_end(&mut bytes)?;
        ensure!(bytes.len() <= 1024 * 1024, "security policy exceeds 1 MiB");
        let policy: Self = serde_json::from_slice(&bytes)?;
        policy.validate()?;
        Ok(policy)
    }
    fn validate(&self) -> Result<()> {
        ensure!(
            self.version == 1 && !self.principals.is_empty() && self.principals.len() <= 256,
            "unsupported security policy version or principal count"
        );
        let mut ids = BTreeSet::new();
        let mut hashes = BTreeSet::new();
        for p in &self.principals {
            ensure!(
                !p.id.is_empty()
                    && p.id.len() <= 64
                    && p.id
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
                    && ids.insert(&p.id),
                "invalid or duplicate principal ID"
            );
            ensure!(
                (1..=2).contains(&p.token_sha256.len()) && p.expires_at > 0,
                "credentials require one or two hashes and an expiry"
            );
            for hash in &p.token_sha256 {
                ensure!(
                    hex_id(hash) && hashes.insert(hash),
                    "invalid or duplicate credential hash"
                );
            }
            ensure!(
                p.native_commands.len() <= 128
                    && p.native_commands.iter().all(|c| c == "*"
                        || (Path::new(c).is_absolute() && c.len() <= 1024 && !c.contains('\0'))),
                "native commands must be absolute paths or explicit *"
            );
            if p.role == Role::Worker {
                ensure!(
                    p.worker_id.as_ref().is_some_and(|id| hex_id(id))
                        && p.native_commands.is_empty(),
                    "workers require an enrolled worker ID and cannot submit commands"
                );
            } else {
                ensure!(p.worker_id.is_none(), "only workers may bind a worker ID");
            }
            ensure!(
                p.role != Role::Observer || p.native_commands.is_empty(),
                "observers cannot execute commands"
            );
        }
        Ok(())
    }
}
fn hex_id(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionPolicy {
    pub native_commands: Vec<String>,
    pub max_task_seconds: u64,
}
impl ExecutionPolicy {
    pub fn trusted_local() -> Self {
        Self {
            native_commands: vec!["*".into()],
            max_task_seconds: 86_400,
        }
    }
    pub fn read(path: &Path) -> Result<Self> {
        let file = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)?;
        let metadata = file.metadata()?;
        // SAFETY: geteuid has no preconditions.
        ensure!(
            metadata.is_file()
                && metadata.mode() & 0o077 == 0
                && metadata.uid() == unsafe { libc::geteuid() },
            "execution policy must be an owner-only regular file owned by this account"
        );
        let mut bytes = Vec::new();
        file.take(64 * 1024 + 1).read_to_end(&mut bytes)?;
        ensure!(bytes.len() <= 64 * 1024, "execution policy too large");
        let policy: Self = serde_json::from_slice(&bytes)?;
        ensure!(
            (1..=86_400).contains(&policy.max_task_seconds)
                && policy.native_commands.len() <= 128
                && policy.native_commands.iter().all(|c| c == "*"
                    || (Path::new(c).is_absolute() && c.len() <= 1024 && !c.contains('\0'))),
            "invalid worker execution policy"
        );
        Ok(policy)
    }
    pub fn permits(&self, task: &mesh_protocol::v1::AssignedTask) -> bool {
        let allowed = |argv: &[String]| {
            !argv.is_empty()
                && argv.len() <= 128
                && argv.iter().map(String::len).sum::<usize>() <= 16 * 1024
                && !argv.iter().any(|s| s.contains('\0'))
                && self
                    .native_commands
                    .iter()
                    .any(|c| c == "*" || c == &argv[0])
        };
        allowed(&task.argv)
            && task
                .checkpoint
                .as_ref()
                .is_none_or(|c| allowed(&c.resume_argv))
    }
}

struct Window {
    since: Instant,
    count: u32,
    principals: std::collections::BTreeMap<String, u32>,
}
#[derive(Clone)]
pub struct Security {
    policy: Arc<RwLock<Option<Policy>>>,
    managed: bool,
    window: Arc<Mutex<Window>>,
}
impl Security {
    pub fn authorize_worker<T: WorkerMessage>(&self, request: Request<T>) -> Result<T, Status> {
        let principal = self.authenticate(&request, Permission::Worker)?;
        if let Some(credentials) = request.get_ref().credentials() {
            principal.worker(&credentials.key)?;
        }
        Ok(request.into_inner())
    }
    pub fn is_managed(&self) -> bool {
        self.managed
    }
    pub fn legacy(worker: &Token, operator: &Token) -> Self {
        let principal = |id: &str, role, token: &Token, commands| Principal {
            id: id.into(),
            role,
            token_sha256: vec![hex::encode(Sha256::digest(token.encoded().as_bytes()))],
            expires_at: u64::MAX,
            worker_id: None,
            native_commands: commands,
        };
        Self::new(
            Policy {
                version: 1,
                principals: vec![
                    principal("local-worker", Role::Worker, worker, vec![]),
                    principal("local-operator", Role::Admin, operator, vec!["*".into()]),
                ],
            },
            false,
        )
    }
    fn new(policy: Policy, managed: bool) -> Self {
        Self {
            policy: Arc::new(RwLock::new(Some(policy))),
            managed,
            window: Arc::new(Mutex::new(Window {
                since: Instant::now(),
                count: 0,
                principals: Default::default(),
            })),
        }
    }
    pub async fn managed(path: PathBuf) -> Result<(Self, tokio::task::JoinHandle<()>)> {
        let initial = path.clone();
        let policy = tokio::task::spawn_blocking(move || Policy::read(&initial)).await??;
        let security = Self::new(policy, true);
        let state = security.policy.clone();
        let task = tokio::spawn(async move {
            let mut timer = tokio::time::interval(Duration::from_secs(1));
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                timer.tick().await;
                let path = path.clone();
                let policy = tokio::task::spawn_blocking(move || Policy::read(&path)).await;
                let value = match policy {
                    Ok(Ok(p)) => Some(p),
                    _ => {
                        tracing::error!("security policy reload failed; denying all requests");
                        None
                    }
                };
                if let Ok(mut guard) = state.write() {
                    *guard = value;
                }
            }
        });
        Ok((security, task))
    }
    /// Global, bounded admission shared across services and connections, before decoding.
    pub fn admit(&self) -> Result<(), Status> {
        let mut w = self
            .window
            .lock()
            .map_err(|_| Status::unavailable("admission unavailable"))?;
        if w.since.elapsed() >= Duration::from_secs(1) {
            w.since = Instant::now();
            w.count = 0;
            w.principals.clear();
        }
        w.count = w.count.saturating_add(1);
        if w.count > 1024 {
            return Err(Status::resource_exhausted(
                "controller request rate exceeded",
            ));
        }
        Ok(())
    }
    pub fn authenticate<T>(
        &self,
        request: &Request<T>,
        permission: Permission,
    ) -> Result<Principal, Status> {
        let value = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .filter(|v| v.len() == 64)
            .ok_or_else(|| Status::unauthenticated("invalid role token"))?;
        let hash = hex::encode(Sha256::digest(value.as_bytes()));
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|_| Status::unavailable("invalid system clock"))?
            .as_secs();
        let guard = self
            .policy
            .read()
            .map_err(|_| Status::unavailable("security policy unavailable"))?;
        let policy = guard
            .as_ref()
            .ok_or_else(|| Status::unavailable("security policy unavailable"))?;
        let mut found = None;
        for p in &policy.principals {
            let mut matched = false;
            for expected in &p.token_sha256 {
                matched |= bool::from(expected.as_bytes().ct_eq(hash.as_bytes()));
            }
            if matched && now < p.expires_at {
                found = Some(p);
            }
        }
        let p = found.ok_or_else(|| Status::unauthenticated("invalid role token"))?;
        // Legacy role errors retain their existing wire status.
        let permitted = p.permits(permission)
            || (matches!(permission, Permission::ArtifactRead) && p.role == Role::Worker);
        if !permitted {
            return Err(Status::new(
                if self.managed {
                    Code::PermissionDenied
                } else {
                    Code::Unauthenticated
                },
                if self.managed {
                    "role does not permit this request"
                } else {
                    "invalid role token"
                },
            ));
        }
        if self.managed && !matches!(permission, Permission::Connect) {
            let mut w = self
                .window
                .lock()
                .map_err(|_| Status::unavailable("admission unavailable"))?;
            let n = w.principals.entry(p.id.clone()).or_default();
            *n += 1;
            if *n > 128 {
                return Err(Status::resource_exhausted(
                    "principal request rate exceeded",
                ));
            }
        }
        Ok(p.clone())
    }
    pub fn authorize<T>(&self, request: Request<T>, permission: Permission) -> Result<T, Status> {
        let principal = self.authenticate(&request, permission)?;
        tracing::debug!(principal = principal.id, "authorized RPC");
        Ok(request.into_inner())
    }
}

pub trait WorkerMessage {
    fn credentials(&self) -> Option<&mesh_protocol::v1::WorkerCredentials>;
}
macro_rules! worker_messages { ($($name:ident),*) => { $(impl WorkerMessage for mesh_protocol::v1::$name { fn credentials(&self) -> Option<&mesh_protocol::v1::WorkerCredentials> { self.credentials.as_ref() } })* }; }
worker_messages!(
    RegisterRequest,
    HeartbeatRequest,
    AcquireRequest,
    ReportRequest,
    DisconnectRequest,
    PublishCheckpointRequest,
    LiveLogUpdate
);

#[cfg(test)]
mod tests {
    use super::*;
    fn policy() -> Policy {
        Policy {
            version: 1,
            principals: vec![Principal {
                id: "alice".into(),
                role: Role::Submitter,
                token_sha256: vec![hex::encode(Sha256::digest("ab".repeat(32).as_bytes()))],
                expires_at: u64::MAX,
                worker_id: None,
                native_commands: vec!["/bin/true".into()],
            }],
        }
    }
    #[test]
    fn principal_rate_is_shared_by_rotating_tokens_and_resets() {
        let mut p = policy();
        p.principals[0]
            .token_sha256
            .push(hex::encode(Sha256::digest("cd".repeat(32).as_bytes())));
        let security = Security::new(p, true);
        let old = crate::authenticated(&Token::parse(&"ab".repeat(32)).unwrap(), ());
        let new = crate::authenticated(&Token::parse(&"cd".repeat(32)).unwrap(), ());
        for _ in 0..128 {
            security.authenticate(&old, Permission::Read).unwrap();
        }
        assert_eq!(
            security
                .authenticate(&new, Permission::Read)
                .err()
                .unwrap()
                .code(),
            Code::ResourceExhausted
        );
        security.window.lock().unwrap().since = Instant::now() - Duration::from_secs(2);
        security.admit().unwrap();
        security.authenticate(&new, Permission::Read).unwrap();
    }

    #[test]
    fn roles_expiry_rotation_revocation_and_execution_are_enforced() {
        let mut p = policy();
        p.validate().unwrap();
        let security = Security::new(p.clone(), true);
        let request = crate::authenticated(&Token::parse(&"ab".repeat(32)).unwrap(), ());
        assert!(security.authenticate(&request, Permission::Read).is_ok());
        assert_eq!(
            security
                .authenticate(&request, Permission::Admin)
                .err()
                .unwrap()
                .code(),
            Code::PermissionDenied
        );
        let mut task = mesh_protocol::v1::Task {
            argv: vec!["/bin/true".into()],
            ..Default::default()
        };
        p.principals[0].execution(&task).unwrap();
        task.checkpoint = Some(mesh_protocol::v1::CheckpointPolicy {
            resume_argv: vec!["/bin/sh".into()],
            ..Default::default()
        });
        assert!(p.principals[0].execution(&task).is_err());
        p.principals[0]
            .token_sha256
            .push(hex::encode(Sha256::digest("cd".repeat(32).as_bytes())));
        *security.policy.write().unwrap() = Some(p.clone());
        let rotated = crate::authenticated(&Token::parse(&"cd".repeat(32)).unwrap(), ());
        assert!(security.authenticate(&rotated, Permission::Submit).is_ok());
        p.principals[0].token_sha256.remove(0);
        *security.policy.write().unwrap() = Some(p.clone());
        assert!(security.authenticate(&request, Permission::Read).is_err());
        p.principals[0].expires_at = 1;
        *security.policy.write().unwrap() = Some(p);
        assert!(security.authenticate(&rotated, Permission::Read).is_err());
        *security.policy.write().unwrap() = None;
        assert!(security.authenticate(&rotated, Permission::Read).is_err());
    }
    #[test]
    fn enrollment_validation_and_admission_fail_closed() {
        let mut p = policy();
        p.principals[0].role = Role::Worker;
        assert!(p.validate().is_err());
        p.principals[0].native_commands.clear();
        p.principals[0].worker_id = Some(crate::worker_id(&[1; 32]));
        p.validate().unwrap();
        assert!(p.principals[0].worker(&[2; 32]).is_err());
        let security = Security::new(p, true);
        for _ in 0..1024 {
            security.admit().unwrap();
        }
        assert_eq!(
            security.admit().unwrap_err().code(),
            Code::ResourceExhausted
        );
    }
    #[test]
    fn policy_rejects_public_files_and_unknown_fields() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("policy");
        fs::write(&path, b"{}").unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(Policy::read(&path).is_err());
        assert!(
            serde_json::from_str::<Policy>(r#"{"version":1,"principals":[],"typo":1}"#).is_err()
        );
    }
}
