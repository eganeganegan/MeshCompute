use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{Read, Write},
    os::unix::{fs::PermissionsExt, process::CommandExt},
    path::Path,
    process::{Command, Stdio},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};

use crate::{
    BACKEND_ABI_VERSION, BackendCapabilities, BackendError, BackendKind, BackendResult,
    Compatibility, DeviceCapability, ExecutionBackend, ExecutionId, ExecutionRequest,
    ExecutionResult, ExecutionState, PerformanceReport, PrepareRequest, PreparedArtifact,
    ResourceEstimate, WorkloadImplementation, runner::ExecutionTable,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeTarget {
    pub os: &'static str,
    pub architecture: &'static str,
    pub format: &'static str,
    pub interpreter: Option<String>,
}

/// Inspect a 64-bit Mach-O or little-endian ELF executable without running it.
pub fn inspect_native_binary(bytes: &[u8]) -> BackendResult<NativeTarget> {
    if bytes.len() >= 20 && &bytes[..4] == b"\x7fELF" {
        if bytes[4] != 2 || bytes[5] != 1 {
            return Err(BackendError::InvalidArtifact(
                "only little-endian 64-bit ELF is supported".into(),
            ));
        }
        if !matches!(bytes[7], 0 | 3) {
            return Err(BackendError::InvalidArtifact(format!(
                "unsupported ELF OS ABI {}",
                bytes[7]
            )));
        }
        let machine = u16::from_le_bytes([bytes[18], bytes[19]]);
        let architecture = match machine {
            62 => "x86_64",
            183 => "aarch64",
            _ => {
                return Err(BackendError::InvalidArtifact(format!(
                    "unsupported ELF machine {machine}"
                )));
            }
        };
        let interpreter = elf_interpreter(bytes)?;
        return Ok(NativeTarget {
            os: "linux",
            architecture,
            format: "elf64",
            interpreter,
        });
    }
    if bytes.len() >= 8 && matches!(&bytes[..4], b"\xca\xfe\xba\xbe" | b"\xca\xfe\xba\xbf") {
        let is_64 = bytes[..4] == [0xca, 0xfe, 0xba, 0xbf];
        let count = u32::from_be_bytes(bytes[4..8].try_into().expect("four bytes")) as usize;
        let entry_size = if is_64 { 32usize } else { 20usize };
        let table_size = count
            .checked_mul(entry_size)
            .and_then(|size| 8usize.checked_add(size))
            .ok_or_else(|| BackendError::InvalidArtifact("Mach-O fat table overflow".into()))?;
        if table_size > bytes.len() {
            return Err(BackendError::InvalidArtifact(
                "Mach-O fat table is truncated".into(),
            ));
        }
        for index in 0..count {
            let entry = &bytes[8 + index * entry_size..8 + (index + 1) * entry_size];
            let cpu = u32::from_be_bytes(entry[..4].try_into().expect("four bytes"));
            if cpu != 0x0100_000c {
                continue;
            }
            let (offset, size) = if is_64 {
                (
                    u64::from_be_bytes(entry[8..16].try_into().expect("eight bytes")),
                    u64::from_be_bytes(entry[16..24].try_into().expect("eight bytes")),
                )
            } else {
                (
                    u64::from(u32::from_be_bytes(
                        entry[8..12].try_into().expect("four bytes"),
                    )),
                    u64::from(u32::from_be_bytes(
                        entry[12..16].try_into().expect("four bytes"),
                    )),
                )
            };
            let start = usize::try_from(offset).map_err(|_| {
                BackendError::InvalidArtifact("Mach-O slice offset overflow".into())
            })?;
            let length = usize::try_from(size)
                .map_err(|_| BackendError::InvalidArtifact("Mach-O slice size overflow".into()))?;
            let end = start.checked_add(length).ok_or_else(|| {
                BackendError::InvalidArtifact("Mach-O slice bounds overflow".into())
            })?;
            let slice = bytes.get(start..end).ok_or_else(|| {
                BackendError::InvalidArtifact("Mach-O ARM64 slice is truncated".into())
            })?;
            let target = inspect_native_binary(slice)?;
            if target.os == "macos" && target.architecture == "aarch64" {
                return Ok(NativeTarget {
                    format: "mach-o-universal",
                    ..target
                });
            }
        }
        return Err(BackendError::InvalidArtifact(
            "Mach-O universal executable has no ARM64 slice".into(),
        ));
    }
    if bytes.len() >= 16 && bytes[..4] == [0xcf, 0xfa, 0xed, 0xfe] {
        let cpu = u32::from_le_bytes(bytes[4..8].try_into().expect("four bytes"));
        if cpu != 0x0100_000c {
            return Err(BackendError::InvalidArtifact(format!(
                "unsupported Mach-O CPU type {cpu:#x}"
            )));
        }
        let file_type = u32::from_le_bytes(bytes[12..16].try_into().expect("four bytes"));
        if file_type != 2 {
            return Err(BackendError::InvalidArtifact(format!(
                "Mach-O file type {file_type} is not executable"
            )));
        }
        return Ok(NativeTarget {
            os: "macos",
            architecture: "aarch64",
            format: "mach-o64",
            interpreter: None,
        });
    }
    Err(BackendError::InvalidArtifact(
        "artifact is not a supported Mach-O ARM64, ELF ARM64, or ELF x86-64 executable".into(),
    ))
}

#[derive(Default)]
pub struct NativeBackend {
    executions: Arc<ExecutionTable>,
}

impl NativeBackend {
    pub fn new() -> Self {
        Self::default()
    }
}

impl ExecutionBackend for NativeBackend {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            abi_version: BACKEND_ABI_VERSION,
            backend: BackendKind::Native,
            backend_version: env!("CARGO_PKG_VERSION").into(),
            available: matches!(std::env::consts::OS, "macos" | "linux")
                && matches!(std::env::consts::ARCH, "aarch64" | "x86_64"),
            reason_unavailable: None,
            os: std::env::consts::OS.into(),
            architecture: std::env::consts::ARCH.into(),
            devices: vec![DeviceCapability {
                id: "cpu:0".into(),
                name: "host CPU".into(),
                memory_bytes: None,
                features: BTreeSet::new(),
            }],
            supported_artifact_formats: BTreeSet::from(["native-executable".into()]),
            supports_cancellation: true,
            supports_determinism: false,
            supports_filesystem_permissions: true,
            host_capabilities: BTreeSet::from(["process".into()]),
        }
    }

    fn compatible(&self, implementation: &WorkloadImplementation) -> Compatibility {
        let capabilities = self.capabilities();
        if implementation.backend != BackendKind::Native {
            return Compatibility::incompatible("implementation is not native");
        }
        if implementation.artifact_format != "native-executable" {
            return Compatibility::incompatible("native artifact format is not supported");
        }
        if !implementation.required_features.is_empty() {
            return Compatibility::incompatible(format!(
                "native runtime cannot verify required features: {}",
                implementation
                    .required_features
                    .iter()
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        if implementation
            .target_os
            .as_ref()
            .is_some_and(|os| os != &capabilities.os)
        {
            return Compatibility::incompatible("operating system does not match");
        }
        if implementation
            .target_architecture
            .as_ref()
            .is_some_and(|arch| arch != &capabilities.architecture)
        {
            return Compatibility::incompatible("CPU architecture does not match");
        }
        Compatibility::compatible()
    }

    fn estimate(
        &self,
        implementation: &WorkloadImplementation,
        _input_bytes: u64,
    ) -> BackendResult<ResourceEstimate> {
        require_compatible(self, implementation)?;
        Ok(ResourceEstimate {
            resources: implementation.resources.clone(),
            predicted_duration: None,
            confidence_ppm: 0,
            basis: "no native execution history".into(),
        })
    }

    fn prepare(&self, request: PrepareRequest) -> BackendResult<PreparedArtifact> {
        require_compatible(self, &request.implementation)?;
        let target = inspect_native_binary(&request.artifact.bytes)?;
        if request
            .implementation
            .target_os
            .as_deref()
            .is_some_and(|os| os != target.os)
            || request
                .implementation
                .target_architecture
                .as_deref()
                .is_some_and(|arch| arch != target.architecture)
        {
            return Err(BackendError::Incompatible(format!(
                "binary target {}-{} does not match its implementation descriptor",
                target.os, target.architecture
            )));
        }
        if target.os != std::env::consts::OS || target.architecture != std::env::consts::ARCH {
            return Err(BackendError::Incompatible(format!(
                "binary target {}-{} cannot run on {}-{}",
                target.os,
                target.architecture,
                std::env::consts::OS,
                std::env::consts::ARCH
            )));
        }
        if let Some(interpreter) = target
            .interpreter
            .as_deref()
            .filter(|interpreter| !Path::new(interpreter).is_file())
        {
            return Err(BackendError::Incompatible(format!(
                "ELF interpreter {interpreter:?} is not installed"
            )));
        }
        Ok(PreparedArtifact {
            implementation: request.implementation,
            artifact: request.artifact,
            backend_data: BTreeMap::from([
                ("target-os".into(), target.os.into()),
                ("target-architecture".into(), target.architecture.into()),
                ("binary-format".into(), target.format.into()),
            ]),
        })
    }

    fn execute(&self, request: ExecutionRequest) -> BackendResult<ExecutionId> {
        if request.determinism.require_deterministic {
            return Err(BackendError::Incompatible(
                "native subprocess determinism cannot be guaranteed".into(),
            ));
        }
        let input_bytes = request.input.len() as u64;
        let implementation_id = request.prepared.implementation.implementation_id.clone();
        Ok(self.executions.start(
            BackendKind::Native,
            implementation_id,
            input_bytes,
            move |control| run_native(request, control),
        ))
    }

    fn cancel(&self, execution: ExecutionId) -> BackendResult<()> {
        self.executions.cancel(execution)
    }

    fn collect(&self, execution: ExecutionId) -> BackendResult<ExecutionResult> {
        self.executions.collect(execution)
    }

    fn performance(&self, execution: ExecutionId) -> BackendResult<PerformanceReport> {
        self.executions.performance(execution)
    }
}

fn elf_interpreter(bytes: &[u8]) -> BackendResult<Option<String>> {
    if bytes.len() < 64 {
        return Err(BackendError::InvalidArtifact(
            "ELF header is truncated".into(),
        ));
    }
    let file_type = u16::from_le_bytes([bytes[16], bytes[17]]);
    if !matches!(file_type, 2 | 3) {
        return Err(BackendError::InvalidArtifact(format!(
            "ELF type {file_type} is not executable"
        )));
    }
    let program_offset = u64::from_le_bytes(bytes[32..40].try_into().expect("eight bytes"));
    let entry_size = u16::from_le_bytes([bytes[54], bytes[55]]) as u64;
    let entry_count = u16::from_le_bytes([bytes[56], bytes[57]]) as u64;
    if entry_count > 0 && entry_size < 56 {
        return Err(BackendError::InvalidArtifact(
            "ELF program header size is invalid".into(),
        ));
    }
    for index in 0..entry_count {
        let start = program_offset
            .checked_add(index.saturating_mul(entry_size))
            .and_then(|value| usize::try_from(value).ok())
            .ok_or_else(|| BackendError::InvalidArtifact("ELF header offset overflow".into()))?;
        let end = start
            .checked_add(56)
            .ok_or_else(|| BackendError::InvalidArtifact("ELF header size overflow".into()))?;
        let header = bytes.get(start..end).ok_or_else(|| {
            BackendError::InvalidArtifact("ELF program header is truncated".into())
        })?;
        if u32::from_le_bytes(header[..4].try_into().expect("four bytes")) != 3 {
            continue;
        }
        let offset = usize::try_from(u64::from_le_bytes(
            header[8..16].try_into().expect("eight bytes"),
        ))
        .map_err(|_| BackendError::InvalidArtifact("ELF interpreter offset overflow".into()))?;
        let size = usize::try_from(u64::from_le_bytes(
            header[32..40].try_into().expect("eight bytes"),
        ))
        .map_err(|_| BackendError::InvalidArtifact("ELF interpreter size overflow".into()))?;
        let value = bytes
            .get(offset..offset.saturating_add(size))
            .ok_or_else(|| BackendError::InvalidArtifact("ELF interpreter is truncated".into()))?;
        let value = value.strip_suffix(&[0]).unwrap_or(value);
        let interpreter = std::str::from_utf8(value)
            .map_err(|error| BackendError::InvalidArtifact(error.to_string()))?;
        if !interpreter.starts_with('/') {
            return Err(BackendError::InvalidArtifact(
                "ELF interpreter path is not absolute".into(),
            ));
        }
        return Ok(Some(interpreter.into()));
    }
    Ok(None)
}

fn run_native(
    request: ExecutionRequest,
    control: Arc<crate::runner::Control>,
) -> BackendResult<(ExecutionResult, Option<u64>)> {
    let started = Instant::now();
    let directory = tempfile::tempdir()?;
    let executable = directory.path().join("workload");
    fs::write(&executable, &request.prepared.artifact.bytes)?;
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o700))?;

    let mut command = Command::new(&executable);
    command
        .args(&request.arguments)
        .env_clear()
        .envs(&request.environment)
        .env(
            "MESH_RANDOM_SEED",
            request.determinism.random_seed.to_string(),
        )
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    if let Some(path) = &request.working_directory {
        command.current_dir(path);
    }
    let memory_bytes = request.limits.memory_bytes;
    // SAFETY: this hook performs only async-signal-safe setrlimit calls in the
    // child immediately before exec. Values are copied into the closure.
    unsafe {
        command.pre_exec(move || {
            if memory_bytes > 0 {
                let limit = libc::rlimit {
                    rlim_cur: memory_bytes,
                    rlim_max: memory_bytes,
                };
                if libc::setrlimit(libc::RLIMIT_AS, &limit) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
            }
            Ok(())
        });
    }
    let mut child = command.spawn()?;
    control.set_process_group(child.id());
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(&request.input)?;
    }
    let capture_limit = usize::try_from(request.limits.max_output_bytes)
        .map_err(|_| BackendError::Limit("output limit exceeds address space".into()))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| BackendError::Execution("native stdout was not piped".into()))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| BackendError::Execution("native stderr was not piped".into()))?;
    let stdout = thread::spawn(move || capture_output(stdout, capture_limit));
    let stderr = thread::spawn(move || capture_output(stderr, capture_limit));
    let deadline = started + request.limits.wall_time;
    let mut stopped = None;
    loop {
        if control.is_cancelled() {
            let _ = child.kill();
            stopped = Some(ExecutionState::Cancelled);
            break;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            stopped = Some(ExecutionState::Failed);
            break;
        }
        if child.try_wait()?.is_some() {
            break;
        }
        thread::sleep(Duration::from_millis(5));
    }
    let status = child.wait()?;
    let (stdout, stdout_truncated) = stdout
        .join()
        .map_err(|_| BackendError::Execution("stdout capture thread panicked".into()))??;
    let (stderr, stderr_truncated) = stderr
        .join()
        .map_err(|_| BackendError::Execution("stderr capture thread panicked".into()))??;
    if stdout_truncated || stderr_truncated {
        return Err(BackendError::Limit("captured output limit".into()));
    }
    if stopped == Some(ExecutionState::Cancelled) {
        return Ok((cancelled(started.elapsed()), None));
    }
    if stopped.is_some() {
        return Err(BackendError::Limit("wall-time limit".into()));
    }
    let state = if status.success() {
        ExecutionState::Succeeded
    } else {
        ExecutionState::Failed
    };
    Ok((
        ExecutionResult {
            state,
            output: stdout.clone(),
            stdout,
            stderr,
            exit_code: status.code(),
            error: (!status.success()).then(|| "native process exited unsuccessfully".into()),
            duration: started.elapsed(),
            peak_memory_bytes: None,
        },
        None,
    ))
}

fn cancelled(duration: Duration) -> ExecutionResult {
    ExecutionResult {
        state: ExecutionState::Cancelled,
        output: Vec::new(),
        stdout: Vec::new(),
        stderr: Vec::new(),
        exit_code: None,
        error: Some("execution cancelled".into()),
        duration,
        peak_memory_bytes: None,
    }
}

fn require_compatible(
    backend: &impl ExecutionBackend,
    implementation: &WorkloadImplementation,
) -> BackendResult<()> {
    let compatible = backend.compatible(implementation);
    if compatible.compatible {
        Ok(())
    } else {
        Err(BackendError::Incompatible(compatible.reasons.join("; ")))
    }
}

#[derive(Debug, Deserialize, Serialize)]
struct ContainerArtifact {
    image: String,
    digest: String,
    os: String,
    architecture: String,
    command: Vec<String>,
}

pub struct ContainerBackend {
    runtime: Option<String>,
    executions: Arc<ExecutionTable>,
}

impl Default for ContainerBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl ContainerBackend {
    pub fn new() -> Self {
        let runtime = ["docker", "podman"].into_iter().find_map(|candidate| {
            Command::new(candidate)
                .arg("version")
                .arg("--format")
                .arg("{{.Client.Version}}")
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .ok()
                .filter(|status| status.success())
                .map(|_| candidate.to_owned())
        });
        Self {
            runtime,
            executions: Arc::new(ExecutionTable::default()),
        }
    }

    fn descriptor(artifact: &crate::Artifact) -> BackendResult<ContainerArtifact> {
        serde_json::from_slice(&artifact.bytes)
            .map_err(|error| BackendError::InvalidArtifact(error.to_string()))
    }
}

impl ExecutionBackend for ContainerBackend {
    fn capabilities(&self) -> BackendCapabilities {
        BackendCapabilities {
            abi_version: BACKEND_ABI_VERSION,
            backend: BackendKind::Container,
            backend_version: env!("CARGO_PKG_VERSION").into(),
            available: self.runtime.is_some(),
            reason_unavailable: self
                .runtime
                .is_none()
                .then(|| "docker or podman not found".into()),
            os: "linux".into(),
            architecture: std::env::consts::ARCH.into(),
            devices: Vec::new(),
            supported_artifact_formats: BTreeSet::from(["oci-image-v1".into()]),
            supports_cancellation: true,
            supports_determinism: false,
            supports_filesystem_permissions: true,
            host_capabilities: BTreeSet::from(["linux-container".into()]),
        }
    }

    fn compatible(&self, implementation: &WorkloadImplementation) -> Compatibility {
        if self.runtime.is_none() {
            return Compatibility::incompatible("container runtime is unavailable");
        }
        if implementation.backend != BackendKind::Container
            || implementation.artifact_format != "oci-image-v1"
        {
            return Compatibility::incompatible("implementation is not a supported OCI image");
        }
        if implementation
            .target_os
            .as_deref()
            .is_some_and(|os| os != "linux")
        {
            return Compatibility::incompatible("only Linux container workloads are supported");
        }
        if implementation.required_features.contains("metal") {
            return Compatibility::incompatible(
                "Linux containers do not provide native Apple Metal access",
            );
        }
        Compatibility::compatible()
    }

    fn estimate(
        &self,
        implementation: &WorkloadImplementation,
        _input_bytes: u64,
    ) -> BackendResult<ResourceEstimate> {
        require_compatible(self, implementation)?;
        Ok(ResourceEstimate {
            resources: implementation.resources.clone(),
            predicted_duration: None,
            confidence_ppm: 0,
            basis: "no container execution history".into(),
        })
    }

    fn prepare(&self, request: PrepareRequest) -> BackendResult<PreparedArtifact> {
        require_compatible(self, &request.implementation)?;
        let descriptor = Self::descriptor(&request.artifact)?;
        if descriptor.os != "linux" {
            return Err(BackendError::Incompatible(
                "container image must declare Linux".into(),
            ));
        }
        if !descriptor.digest.starts_with("sha256:") {
            return Err(BackendError::InvalidArtifact(
                "container image must be pinned by sha256 digest".into(),
            ));
        }
        if request
            .implementation
            .target_architecture
            .as_ref()
            .is_some_and(|arch| arch != &descriptor.architecture)
        {
            return Err(BackendError::Incompatible(
                "container architecture does not match its descriptor".into(),
            ));
        }
        if normalize_architecture(&descriptor.architecture)
            != normalize_architecture(std::env::consts::ARCH)
        {
            return Err(BackendError::Incompatible(format!(
                "container architecture {} cannot execute natively on {}",
                descriptor.architecture,
                std::env::consts::ARCH
            )));
        }
        let runtime = self.runtime.as_ref().expect("compatibility checked");
        let reference = format!("{}@{}", descriptor.image, descriptor.digest);
        let inspected = Command::new(runtime)
            .args([
                "image",
                "inspect",
                "--format",
                "{{.Os}} {{.Architecture}} {{json .RepoDigests}}",
                &reference,
            ])
            .output()?;
        if !inspected.status.success() {
            return Err(BackendError::InvalidArtifact(format!(
                "pinned image {reference} is not present locally"
            )));
        }
        let inspected = String::from_utf8(inspected.stdout)
            .map_err(|error| BackendError::InvalidArtifact(error.to_string()))?;
        let mut fields = inspected.split_whitespace();
        let matches_platform = fields.next() == Some("linux")
            && fields.next().is_some_and(|architecture| {
                normalize_architecture(architecture)
                    == normalize_architecture(&descriptor.architecture)
            });
        if !matches_platform || !inspected.contains(&descriptor.digest) {
            return Err(BackendError::Incompatible(format!(
                "local image metadata does not match linux-{} at {}",
                descriptor.architecture, descriptor.digest
            )));
        }
        Ok(PreparedArtifact {
            implementation: request.implementation,
            artifact: request.artifact,
            backend_data: BTreeMap::from([
                ("runtime".into(), runtime.clone()),
                ("image".into(), reference),
            ]),
        })
    }

    fn execute(&self, request: ExecutionRequest) -> BackendResult<ExecutionId> {
        if request.determinism.require_deterministic {
            return Err(BackendError::Incompatible(
                "container determinism cannot be guaranteed".into(),
            ));
        }
        let descriptor = Self::descriptor(&request.prepared.artifact)?;
        let runtime = request
            .prepared
            .backend_data
            .get("runtime")
            .cloned()
            .ok_or_else(|| BackendError::InvalidArtifact("runtime was not prepared".into()))?;
        let image = request
            .prepared
            .backend_data
            .get("image")
            .cloned()
            .ok_or_else(|| BackendError::InvalidArtifact("image was not prepared".into()))?;
        let input_bytes = request.input.len() as u64;
        let implementation_id = request.prepared.implementation.implementation_id.clone();
        Ok(self.executions.start(
            BackendKind::Container,
            implementation_id,
            input_bytes,
            move |control| run_container(request, control, runtime, image, descriptor.command),
        ))
    }

    fn cancel(&self, execution: ExecutionId) -> BackendResult<()> {
        self.executions.cancel(execution)
    }

    fn collect(&self, execution: ExecutionId) -> BackendResult<ExecutionResult> {
        self.executions.collect(execution)
    }

    fn performance(&self, execution: ExecutionId) -> BackendResult<PerformanceReport> {
        self.executions.performance(execution)
    }
}

fn normalize_architecture(value: &str) -> &str {
    match value {
        "arm64" => "aarch64",
        "amd64" => "x86_64",
        value => value,
    }
}

fn run_container(
    request: ExecutionRequest,
    control: Arc<crate::runner::Control>,
    runtime: String,
    image: String,
    mut workload_command: Vec<String>,
) -> BackendResult<(ExecutionResult, Option<u64>)> {
    let started = Instant::now();
    let mut command = Command::new(runtime);
    command.args([
        "run",
        "--rm",
        "--interactive",
        "--network",
        "none",
        "--read-only",
    ]);
    if request.limits.memory_bytes > 0 {
        command.args(["--memory", &request.limits.memory_bytes.to_string()]);
    }
    for permission in &request.filesystem {
        let mode = if permission.write { "rw" } else { "ro" };
        command.args([
            "--mount",
            &format!(
                "type=bind,src={},dst={},{}",
                permission.host_path.display(),
                permission.guest_path.display(),
                mode
            ),
        ]);
    }
    for (name, value) in &request.environment {
        command.args(["--env", &format!("{name}={value}")]);
    }
    workload_command.extend(request.arguments);
    command
        .arg(image)
        .args(workload_command)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    let mut child = command.spawn()?;
    control.set_process_group(child.id());
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(&request.input)?;
    }
    let capture_limit = usize::try_from(request.limits.max_output_bytes)
        .map_err(|_| BackendError::Limit("output limit exceeds address space".into()))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| BackendError::Execution("container stdout was not piped".into()))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| BackendError::Execution("container stderr was not piped".into()))?;
    let stdout = thread::spawn(move || capture_output(stdout, capture_limit));
    let stderr = thread::spawn(move || capture_output(stderr, capture_limit));
    let deadline = started + request.limits.wall_time;
    let mut stopped = None;
    loop {
        if control.is_cancelled() {
            let _ = child.kill();
            stopped = Some(ExecutionState::Cancelled);
            break;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            stopped = Some(ExecutionState::Failed);
            break;
        }
        if child.try_wait()?.is_some() {
            break;
        }
        thread::sleep(Duration::from_millis(5));
    }
    let status = child.wait()?;
    let (stdout, stdout_truncated) = stdout
        .join()
        .map_err(|_| BackendError::Execution("stdout capture thread panicked".into()))??;
    let (stderr, stderr_truncated) = stderr
        .join()
        .map_err(|_| BackendError::Execution("stderr capture thread panicked".into()))??;
    if stdout_truncated || stderr_truncated {
        return Err(BackendError::Limit("captured output limit".into()));
    }
    if stopped == Some(ExecutionState::Cancelled) {
        return Ok((cancelled(started.elapsed()), None));
    }
    if stopped.is_some() {
        return Err(BackendError::Limit("wall-time limit".into()));
    }
    Ok((
        ExecutionResult {
            state: if status.success() {
                ExecutionState::Succeeded
            } else {
                ExecutionState::Failed
            },
            output: stdout.clone(),
            stdout,
            stderr,
            exit_code: status.code(),
            error: (!status.success()).then(|| "container exited unsuccessfully".into()),
            duration: started.elapsed(),
            peak_memory_bytes: None,
        },
        None,
    ))
}

fn capture_output(mut reader: impl Read, limit: usize) -> std::io::Result<(Vec<u8>, bool)> {
    let mut retained = Vec::new();
    let mut truncated = false;
    let mut buffer = [0; 8192];
    loop {
        let count = reader.read(&mut buffer)?;
        if count == 0 {
            return Ok((retained, truncated));
        }
        let available = limit.saturating_sub(retained.len());
        let keep = available.min(count);
        retained.extend_from_slice(&buffer[..keep]);
        truncated |= keep < count;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ResourceRequest;

    #[test]
    fn identifies_supported_binary_targets() {
        let mut elf = vec![0; 64];
        elf[..6].copy_from_slice(b"\x7fELF\x02\x01");
        elf[16..18].copy_from_slice(&2u16.to_le_bytes());
        elf[18..20].copy_from_slice(&183u16.to_le_bytes());
        assert_eq!(inspect_native_binary(&elf).unwrap().architecture, "aarch64");

        let mut macho = vec![0; 16];
        macho[..4].copy_from_slice(&[0xcf, 0xfa, 0xed, 0xfe]);
        macho[4..8].copy_from_slice(&0x0100_000cu32.to_le_bytes());
        macho[12..16].copy_from_slice(&2u32.to_le_bytes());
        assert_eq!(inspect_native_binary(&macho).unwrap().os, "macos");

        let mut universal = vec![0; 28 + macho.len()];
        universal[..4].copy_from_slice(&[0xca, 0xfe, 0xba, 0xbe]);
        universal[4..8].copy_from_slice(&1u32.to_be_bytes());
        universal[8..12].copy_from_slice(&0x0100_000cu32.to_be_bytes());
        universal[16..20].copy_from_slice(&28u32.to_be_bytes());
        universal[20..24].copy_from_slice(&(macho.len() as u32).to_be_bytes());
        universal[28..].copy_from_slice(&macho);
        assert_eq!(
            inspect_native_binary(&universal).unwrap().format,
            "mach-o-universal"
        );
    }

    #[test]
    fn rejects_wrong_or_unknown_binary_targets() {
        assert!(inspect_native_binary(b"#!/bin/sh").is_err());
        let mut elf = vec![0; 64];
        elf[..6].copy_from_slice(b"\x7fELF\x02\x01");
        elf[16..18].copy_from_slice(&2u16.to_le_bytes());
        elf[18..20].copy_from_slice(&40u16.to_le_bytes());
        assert!(inspect_native_binary(&elf).is_err());
    }

    #[test]
    fn linux_containers_never_accept_metal() {
        let backend = ContainerBackend {
            runtime: Some("test-runtime".into()),
            executions: Arc::new(ExecutionTable::default()),
        };
        let implementation = WorkloadImplementation {
            operation: "vector-add".into(),
            implementation_id: "metal-container".into(),
            backend: BackendKind::Container,
            artifact_format: "oci-image-v1".into(),
            entry_point: "main".into(),
            target_os: Some("linux".into()),
            target_architecture: None,
            required_features: BTreeSet::from(["metal".into()]),
            resources: ResourceRequest::default(),
            numerical_contract: crate::workloads::f32_contract("vector-add"),
        };
        let compatibility = backend.compatible(&implementation);
        assert!(!compatibility.compatible);
        assert!(compatibility.reasons[0].contains("Metal"));
    }
}
