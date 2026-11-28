use std::{
    fs::OpenOptions,
    hint::black_box,
    io::Write,
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

#[derive(Debug, serde::Serialize)]
pub struct Calibration {
    pub measured_at_ms: u64,
    pub integer_ops_per_second: f64,
    pub floating_point_ops_per_second: f64,
    pub memory_copy_bytes_per_second: f64,
    pub storage_write_bytes_per_second: Option<f64>,
    pub network_echo_bytes_per_second: Option<f64>,
}

pub fn calibrate(directory: &Path) -> Calibration {
    const ITERATIONS: u32 = 1_000_000;
    const LENGTH: usize = 8 * 1024 * 1024;
    let start = Instant::now();
    let mut value = black_box(1u64);
    for _ in 0..ITERATIONS {
        value = black_box(value)
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1);
    }
    black_box(value);
    let integer = rate(u64::from(ITERATIONS) * 2, start);
    let start = Instant::now();
    let mut value = black_box(0.5f64);
    for _ in 0..ITERATIONS {
        value = black_box(value) * 0.999_999 + 0.000_001;
    }
    black_box(value);
    let float = rate(u64::from(ITERATIONS) * 2, start);
    let source = vec![7u8; LENGTH];
    let mut destination = vec![0u8; LENGTH];
    destination.fill(1);
    let start = Instant::now();
    for _ in 0..16 {
        black_box(&mut destination).copy_from_slice(black_box(&source));
    }
    let memory = rate(16 * LENGTH as u64, start);
    Calibration {
        measured_at_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|time| u64::try_from(time.as_millis()).ok())
            .unwrap_or(0),
        integer_ops_per_second: integer,
        floating_point_ops_per_second: float,
        memory_copy_bytes_per_second: memory,
        storage_write_bytes_per_second: storage_write(directory, &source),
        network_echo_bytes_per_second: None,
    }
}

fn rate(amount: u64, start: Instant) -> f64 {
    amount as f64 / start.elapsed().as_secs_f64().max(1e-9)
}

fn storage_write(directory: &Path, data: &[u8]) -> Option<f64> {
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);
    let path = directory.join(format!(
        ".mesh-calibration-{}-{}",
        std::process::id(),
        SEQUENCE.fetch_add(1, Ordering::Relaxed)
    ));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .ok()?;
    let start = Instant::now();
    let result = file
        .write_all(data)
        .and_then(|()| file.sync_all())
        .ok()
        .map(|()| rate(data.len() as u64, start));
    drop(file);
    let _ = std::fs::remove_file(path);
    result
}
