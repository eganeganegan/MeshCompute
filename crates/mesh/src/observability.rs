//! Bounded, lossy diagnostic output: a slow log consumer never blocks a workload.
use anyhow::Result;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

pub struct Guard {
    _writer: tracing_appender::non_blocking::WorkerGuard,
    #[cfg(feature = "otel")]
    provider: Option<opentelemetry_sdk::trace::TracerProvider>,
}

pub fn init() -> Result<Guard> {
    let (writer, guard) = tracing_appender::non_blocking::NonBlockingBuilder::default()
        .buffered_lines_limit(256)
        .lossy(true)
        .finish(std::io::stderr());
    let base = tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "mesh=info".into()),
        )
        .with(
            tracing_subscriber::fmt::layer()
                .json()
                .with_writer(writer)
                .with_current_span(true),
        );
    #[cfg(feature = "otel")]
    {
        use opentelemetry::trace::TracerProvider as _;
        use opentelemetry_otlp::WithExportConfig;
        use opentelemetry_sdk::{
            runtime::TokioCurrentThread,
            trace::{BatchConfigBuilder, BatchSpanProcessor, Sampler, TracerProvider},
        };
        // Export is explicitly enabled and bounded; no collector is contacted by default.
        let provider = if std::env::var_os("MESH_OTEL").is_some_and(|v| v == "1") {
            let exporter = opentelemetry_otlp::SpanExporter::builder()
                .with_tonic()
                .with_timeout(std::time::Duration::from_secs(2))
                .build()?;
            let batch = BatchSpanProcessor::builder(exporter, TokioCurrentThread)
                .with_batch_config(
                    BatchConfigBuilder::default()
                        .with_max_queue_size(256)
                        .with_max_export_batch_size(64)
                        .build(),
                )
                .build();
            Some(
                TracerProvider::builder()
                    .with_span_processor(batch)
                    .with_sampler(Sampler::TraceIdRatioBased(0.1))
                    .build(),
            )
        } else {
            None
        };
        let layer = provider
            .as_ref()
            .map(|p| tracing_opentelemetry::layer().with_tracer(p.tracer("mesh-runtime")));
        base.with(layer).try_init()?;
        Ok(Guard {
            _writer: guard,
            provider,
        })
    }
    #[cfg(not(feature = "otel"))]
    {
        anyhow::ensure!(
            std::env::var_os("MESH_OTEL").is_none_or(|v| v != "1"),
            "MESH_OTEL=1 requires --features otel"
        );
        base.try_init()?;
        Ok(Guard { _writer: guard })
    }
}

#[cfg(feature = "otel")]
impl Drop for Guard {
    fn drop(&mut self) {
        if let Some(provider) = self.provider.take() {
            let _ = provider.shutdown();
        }
    }
}
