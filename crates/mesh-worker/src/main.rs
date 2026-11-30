use std::{
    env,
    io::{self, Write},
    process::ExitCode,
};

use mesh_hardware::Hardware;

const USAGE: &str = "\
Usage: mesh-worker inspect [--benchmark]
       mesh-worker telemetry [--interval-ms N] [--samples N]
       mesh-worker --help
       mesh-worker --version

The inspect command writes hardware inventory and optional calibration as JSON.";

fn main() -> ExitCode {
    let args: Vec<_> = env::args_os().skip(1).collect();
    match args.as_slice() {
        [command] if command == "inspect" => {
            if let Err(error) = inspect(false) {
                eprintln!("mesh-worker: inspect failed: {error}");
                return ExitCode::FAILURE;
            }
        }
        [command, flag] if command == "inspect" && flag == "--benchmark" => {
            if let Err(error) = inspect(true) {
                eprintln!("mesh-worker: inspect failed: {error}");
                return ExitCode::FAILURE;
            }
        }
        [command, rest @ ..] if command == "telemetry" => {
            if let Err(error) = telemetry(rest) {
                eprintln!("mesh-worker: {error}");
                return ExitCode::from(2);
            }
        }
        [flag] if flag == "--help" || flag == "-h" => println!("{USAGE}"),
        [command, flag] if command == "inspect" && (flag == "--help" || flag == "-h") => {
            println!("{USAGE}");
        }
        [flag] if flag == "--version" || flag == "-V" => {
            println!("mesh-worker {}", env!("CARGO_PKG_VERSION"));
        }
        _ => {
            eprintln!("mesh-worker: expected a command or option\n\n{USAGE}");
            return ExitCode::from(2);
        }
    }
    ExitCode::SUCCESS
}

fn inspect(benchmark: bool) -> io::Result<()> {
    let hardware = Hardware::discover()
        .map_err(|error| io::Error::new(error.kind(), format!("CPU parallelism: {error}")))?;
    let mut report = serde_json::to_value(hardware)?;
    report["schema_version"] = 1.into();
    report["telemetry"] =
        serde_json::to_value(mesh_hardware::TelemetrySampler::default().sample())?;

    if benchmark {
        report["calibration"] =
            serde_json::to_value(mesh_hardware::calibrate(&env::current_dir()?))?;
    }

    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, &report)?;
    stdout.write_all(b"\n")?;
    stdout.flush()
}

fn telemetry(args: &[std::ffi::OsString]) -> Result<(), Box<dyn std::error::Error>> {
    let mut interval = 1000u64;
    let mut samples = 2u64;
    let mut seen = std::collections::BTreeSet::new();
    for pair in args.chunks(2) {
        if pair.len() != 2 {
            return Err("telemetry options require values".into());
        }
        let key = pair[0].to_str().ok_or("invalid option")?;
        if !seen.insert(key) {
            return Err("duplicate telemetry option".into());
        }
        let value = pair[1].to_str().ok_or("invalid value")?.parse::<u64>()?;
        match key {
            "--interval-ms" => interval = value,
            "--samples" => samples = value,
            _ => return Err("unknown telemetry option".into()),
        }
    }
    if !(100..=60_000).contains(&interval) || !(1..=1_000_000).contains(&samples) {
        return Err("interval must be 100..60000 ms; samples must be 1..1000000".into());
    }
    let mut sampler = mesh_hardware::TelemetrySampler::default();
    let mut stdout = io::stdout().lock();
    for index in 0..samples {
        if index > 0 {
            std::thread::sleep(std::time::Duration::from_millis(interval));
        }
        serde_json::to_writer(&mut stdout, &sampler.sample())?;
        stdout.write_all(b"\n")?;
        stdout.flush()?;
    }
    Ok(())
}
