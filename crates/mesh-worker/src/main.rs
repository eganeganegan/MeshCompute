use std::{
    env,
    io::{self, Write},
    process::ExitCode,
};

use mesh_hardware::Hardware;

const USAGE: &str = "\
Usage: mesh-worker inspect
       mesh-worker --help
       mesh-worker --version

The inspect command writes local CPU and system memory information as JSON.";

fn main() -> ExitCode {
    let args: Vec<_> = env::args_os().skip(1).collect();
    match args.as_slice() {
        [command] if command == "inspect" => {
            if let Err(error) = inspect() {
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

fn inspect() -> io::Result<()> {
    let hardware = Hardware::discover()
        .map_err(|error| io::Error::new(error.kind(), format!("CPU parallelism: {error}")))?;
    let report = serde_json::json!({
        "schema_version": 1,
        "os": hardware.os,
        "arch": hardware.arch,
        "cpu_parallelism": hardware.cpu_parallelism.get(),
        "system_memory_bytes": hardware.system_memory_bytes,
    });

    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, &report)?;
    stdout.write_all(b"\n")?;
    stdout.flush()
}
