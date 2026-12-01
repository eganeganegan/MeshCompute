use meshffi::engine;
use serde_json::json;
use std::{hint::black_box, time::Instant};
fn main() {
    let a: Vec<_> = std::env::args().collect();
    let op = &a[1];
    let bytes: usize = a[2].parse().unwrap();
    let iterations: usize = a[3].parse().unwrap();
    assert!(bytes <= engine::MAX_DATA && (1..=1000000).contains(&iterations));
    let payload = vec![42; bytes];
    let metadata = br#"{"api_version":1,"op":"echo"}"#;
    let operation = || {
        if op == "version" {
            black_box(engine::ABI_VERSION);
            return;
        }
        let request = engine::start(0, metadata, payload.clone()).unwrap();
        loop {
            if let Some(reply) = engine::poll(request, 1000).unwrap() {
                assert_eq!(reply.data.len(), bytes);
                break;
            }
        }
        engine::release(request).unwrap();
    };
    for _ in 0..32 {
        operation();
    }
    let samples: Vec<_> = (0..7)
        .map(|_| {
            let start = Instant::now();
            for _ in 0..iterations {
                operation();
            }
            start.elapsed().as_nanos() as f64 / iterations as f64
        })
        .collect();
    println!(
        "{}",
        json!({"language":"rust-direct","operation":op,"bytes":bytes,"iterations":iterations,"batch_mean_ns":samples})
    );
}
