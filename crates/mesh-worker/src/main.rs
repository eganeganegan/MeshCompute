use std::{
    env,
    io::{self, Write},
    process::ExitCode,
};

use mesh_hardware::Hardware;

const USAGE: &str = "\
Usage: mesh-worker inspect [--benchmark]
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

    if benchmark {
        report["calibration"] =
            serde_json::to_value(mesh_hardware::calibrate(&env::current_dir()?))?;
    }

    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, &report)?;
    stdout.write_all(b"\n")?;
    stdout.flush()
}
