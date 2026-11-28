//! Where `tracing` goes: a console of the caller's choosing and, when
//! `OTEL_EXPORTER_OTLP_ENDPOINT` is set, OpenTelemetry export to a collector such as Jaeger.
//!
//! The spans worth exporting are the ones tagged `info_hash` (a dial, a tracker announce, a DHT
//! lookup, a peer connection, a piece; see `torrent_swarm`, `announcer`, `metadata`) and
//! whatever happens inside them. Everything else is left to the console.

use opentelemetry::trace::TracerProvider as _;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing::Level;
use tracing_subscriber::filter::Targets;
use tracing_subscriber::layer::{Layer, SubscriberExt};
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Registry};

pub type ConsoleLayer = Box<dyn Layer<Registry> + Send + Sync>;

/// The installed telemetry. Dropping it flushes whatever OTLP export hasn't gone out yet.
pub struct Telemetry {
    otlp: Option<SdkTracerProvider>,
}

impl Telemetry {
    /// Installs the process's global `tracing` subscriber: `console` filtered by `RUST_LOG`
    /// (default `info`), and OTLP export if `OTEL_EXPORTER_OTLP_ENDPOINT` is set
    /// (`OTEL_EXPORTER_OTLP_PROTOCOL` and friends are honoured; the default is http/protobuf
    /// on port 4318). Each has its own filter, so a quiet console doesn't starve the traces
    /// of the debug events inside spans.
    pub fn install(console: ConsoleLayer) -> anyhow::Result<Self> {
        let console_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
        let (otlp_layer, otlp) = match otlp_provider() {
            Ok(Some(provider)) => {
                let tracer = provider.tracer("downloader");
                let in_spans = Targets::new()
                    .with_target("downloader", Level::DEBUG)
                    .with_target("midwest_mainline", Level::WARN);
                let layer = tracing_opentelemetry::layer().with_tracer(tracer).with_filter(in_spans);
                (Some(layer), Some(provider))
            }
            Ok(None) => (None, None),
            Err(e) => {
                eprintln!("OpenTelemetry export is off: {e:#}");
                (None, None)
            }
        };
        tracing_subscriber::registry()
            .with(console.with_filter(console_filter))
            .with(otlp_layer)
            .try_init()?;
        if otlp.is_some() {
            tracing::info!("exporting traces over OTLP");
        }
        Ok(Self { otlp })
    }
}

impl Drop for Telemetry {
    fn drop(&mut self) {
        if let Some(provider) = self.otlp.take() {
            let _ = provider.shutdown();
        }
    }
}

fn otlp_provider() -> anyhow::Result<Option<SdkTracerProvider>> {
    if std::env::var_os("OTEL_EXPORTER_OTLP_ENDPOINT").is_none()
        && std::env::var_os("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT").is_none()
    {
        return Ok(None);
    }
    let exporter = opentelemetry_otlp::SpanExporter::builder().with_http().build()?;
    let resource = opentelemetry_sdk::Resource::builder()
        .with_service_name("downloader")
        .build();
    Ok(Some(
        SdkTracerProvider::builder()
            .with_batch_exporter(exporter)
            .with_resource(resource)
            .build(),
    ))
}
