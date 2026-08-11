use clap::Parser;
use opentelemetry::trace::TracerProvider;
use opentelemetry_otlp::SpanExporter;
use opentelemetry_resource_detectors::HostResourceDetector;
use opentelemetry_resource_detectors::{OsResourceDetector, ProcessResourceDetector};
use opentelemetry_sdk::trace::{RandomIdGenerator, Sampler, SdkTracerProvider};
use opsqueue::common::extension::{CoreApi, Extension};
use opsqueue::delegation::extension::DelegationExtension;
use opsqueue::tracing::as_dyn_error;
use opsqueue::{common::submission::db::periodically_cleanup_old, config::Config, prometheus};
use std::{
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::Level;
use tracing::level_filters::LevelFilter;

fn main() {
    println!(
        "Starting Opsqueue {}\nHello, hello!",
        opsqueue::version_info()
    );

    // Sentry has to be initialized before starting the Tokio runtime
    let _sentry_guard = init_sentry();
    async_main();
}

#[tokio::main]
/// Initialize and run the Opsqueue application runtime.
///
/// # Panics
///
/// Panics if database initialization times out.
pub async fn async_main() {
    let config = Box::leak(Box::new(Config::parse()));

    let _tracing_guard = setup_tracing();
    tracing::info!("Finished setting up tracing subscriber");

    let server_addr = Box::from(format!("0.0.0.0:{}", config.port));
    let app_healthy_flag = Arc::new(AtomicBool::new(false));

    let cancellation_token = CancellationToken::new();

    // Set up Prometheus early because metrics that try to register before it is set up
    // will not be seen otherwise
    let prometheus_config = opsqueue::prometheus::setup_prometheus();

    let db_pool = tokio::time::timeout(
        Duration::from_secs(10),
        opsqueue::db::open_and_setup(&config.database_filename, config.max_read_pool_size),
    )
    .await
    .expect("Timed out while initiating the database");

    // Triggered when new submissions are inserted, or existing submissions are retried.
    // Used to wake consumers when new work is available.
    //
    // Notifications are triggered *after* mutation. That is, after a transaction completes.
    // Meaning that it might happen that a notification is missed. However, this is generally safe,
    // since the failing submission will be picked up as usual whenever another
    // notification is sent.
    //
    // TODO(https://github.com/channable/opsqueue/issues/193): Incorporate a fallback timer, such
    //  that consumers check for new work at least every x seconds?
    let notify_on_insert = Arc::new(Notify::new());
    // Triggered when a submission's status changes.
    // Exposed via the CoreApi for use in extensions (e.g. the delegation extension).
    //
    // Notifications are triggered *after* mutation. That is, after a transaction completes.
    // Meaning that it might happen that a notification is missed. It is the extension's
    // responsibility to deal with this. For instance, by checking for new work at least every x
    // seconds.
    //
    // The channel is a bounded ringbuffer, so when its configured capacity is exceeded pending
    // events will be overwritten. Receivers will get a `RecvError::Lagged` in that case and may
    // need to do a full scan for available work.
    //
    // Receiver is dropped because listeners subscribe independently
    let (submission_status_changed_tx, _) =
        tokio::sync::broadcast::channel(config.submission_status_change_channel_capacity);

    let core_api = CoreApi::new(
        db_pool.clone(),
        notify_on_insert.clone(),
        submission_status_changed_tx.clone(),
    );

    let mut extensions: Vec<Box<dyn Extension>> = Vec::new();
    if let Some(delegation_server_url) = &config.delegation_server_url {
        extensions.push(Box::new(DelegationExtension::new(
            cancellation_token.clone(),
            core_api,
            delegation_server_url.clone(),
            config.delegation_full_scan_period.into(),
            config.delegation_debounce_period.into(),
            config.delegation_batch_size,
        )));
    }

    moro_local::async_scope!(|scope| {
        let checkpoint_handle = scope.spawn(db_pool.periodically_checkpoint_wal());

        let server_handle = scope.spawn(opsqueue::server::serve_producer_and_consumer(
            config,
            &server_addr,
            &db_pool,
            config.reservation_expiration.into(),
            &cancellation_token,
            &app_healthy_flag,
            prometheus_config,
            notify_on_insert,
            submission_status_changed_tx,
            &extensions,
        ));

        let max_age = config.max_submission_age.into();

        let cleanup_handle = scope.spawn(periodically_cleanup_old(&db_pool, max_age, &extensions));

        let prometheus_handle = scope.spawn(prometheus::periodically_calculate_scaling_metrics(
            &db_pool,
            &cancellation_token,
        ));

        // Set up complete. Start up watchdog, which will mark app healthy when appropriate
        let watchdog_handle = scope.spawn(opsqueue::server::app_watchdog(
            app_healthy_flag.clone(),
            &db_pool,
            cancellation_token.clone(),
        ));

        tracing::info!(
            "Startup of Opsqueue ({}) complete.",
            opsqueue::version_info()
        );

        tokio::select! {
            () = checkpoint_handle => {
                tracing::error!("Checkpointing task exited unexpectedly");
            },
            _ = server_handle => {
                tracing::error!("Server task exited unexpectedly");
            },
            () = cleanup_handle => {
                tracing::error!("Cleanup task exited unexpectedly");
            },
            () = prometheus_handle => {
                tracing::error!("Prometheus metrics calculation task exited unexpectedly");
            },
            () = watchdog_handle => {
                tracing::error!("Watchdog task exited unexpectedly");
            },
            res = tokio::signal::ctrl_c() => {
                match res {
                    Ok(()) => tracing::warn!("Received Ctrl-C signal"),
                    Err(ref err) => tracing::error!(error = as_dyn_error(err), "Error while waiting for Ctrl-C signal"),
                }
            },
        };

        tracing::warn!("Opsqueue is shutting down");

        // Trigger graceful shutdown
        cancellation_token.cancel();

        // Gives things a little time to shut down, but not much :-)
        tokio::time::sleep(Duration::from_millis(500)).await;
        scope.terminate::<()>(()).await;
    })
    .await;

    println!();
    println!(
        "Graceful shutdown of Opsqueue {} completed.\nGoodbye!",
        opsqueue::version_info()
    );
}

/// Starts up the Sentry client to forward errors/panics to it.
///
/// `SENTRY_DSN`, `SENTRY_ENVIRONMENT` and `SENTRY_RELEASE`
/// are expected to be set as environment variables
/// (and if unset, Sentry support is turned off)
fn init_sentry() -> sentry::ClientInitGuard {
    // Keep Sentry trace sampling disabled; traces go to OpenTelemetry.
    let options = sentry::ClientOptions::new()
        .traces_sample_rate(0.0)
        .send_default_pii(true)
        .maybe_release(sentry::release_name!())
        .in_app_include(["opsqueue::"]);
    sentry::init(options)
}

struct OtelGuard {
    provider: SdkTracerProvider,
}

impl Drop for OtelGuard {
    fn drop(&mut self) {
        let _ = self.provider.force_flush();
        let _ = self.provider.shutdown();
    }
}

#[must_use]
fn setup_tracing() -> OtelGuard {
    use tracing_subscriber::filter::filter_fn;
    use tracing_subscriber::prelude::*;

    // By default log at INFO level (which includes the less verbose WARN and ERROR levels).
    // This can be overridden using the RUST_LOG env var.
    //
    // Some examples are `RUST_LOG=debug` (use DEBUG level everywhere) and `RUST_LOG="info, opsqueue=trace"` (use INFO level everywhere, but for content of the opsqueue crate, use the most verbose TRACE level).
    //
    // c.f. https://docs.rs/env_logger/latest/env_logger/#enabling-logging
    // and https://docs.rs/tracing-subscriber/latest/tracing_subscriber/filter/struct.EnvFilter.html#directives
    let log_filter = tracing_subscriber::EnvFilter::builder()
        .with_default_directive(LevelFilter::INFO.into())
        .from_env_lossy();

    let provider = otel_tracer_provider();
    let tracer = provider.tracer("opsqueue");

    tracing_subscriber::registry()
        .with(log_filter)
        .with(
            tracing_subscriber::fmt::layer()
                .with_line_number(true)
                .with_thread_ids(true)
                .with_target(true),
        )
        .with(tracing_opentelemetry::OpenTelemetryLayer::new(tracer))
        .with(sentry_tracing::SpanLayer::new().with_filter(LevelFilter::INFO))
        .with(
            sentry_tracing::BreadcrumbLayer::new().with_filter(filter_fn(|metadata| {
                matches!(*metadata.level(), Level::WARN | Level::INFO)
            })),
        )
        .with(sentry_tracing::ErrorLayer::new().with_filter(LevelFilter::ERROR))
        .init();

    OtelGuard { provider }
}

/// Builds the tracer configuration for OpenTelemetry,
/// including the desired sampling rate and exporter to use.
fn otel_tracer_provider() -> SdkTracerProvider {
    // Allow overriding the default trace sample rate using an environment variable.
    // By default, 1% is used.
    // Note that if a producer or consumer request arrives at Opsqueue
    // with the appropriate traceparent header set,
    // the trace will be sampled regardless of this value.
    let default_trace_sample_rate: f64 = std::env::var("OPSQUEUE_OTEL_DEFAULT_TRACE_SAMPLE_RATE")
        .ok()
        .and_then(|x| x.parse().ok())
        .unwrap_or(1.0);

    let exporter = SpanExporter::builder().with_http().build().unwrap();
    let sampler = Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(
        default_trace_sample_rate,
    )));
    let provider: SdkTracerProvider = SdkTracerProvider::builder()
        .with_batch_exporter(exporter)
        .with_sampler(sampler)
        .with_id_generator(RandomIdGenerator::default())
        .with_resource(otel_resource())
        .build();

    opentelemetry::global::set_tracer_provider(provider.clone());

    provider
}

fn otel_resource() -> opentelemetry_sdk::Resource {
    use opentelemetry_semantic_conventions::attribute::{SERVICE_NAME, SERVICE_VERSION};
    opentelemetry_sdk::Resource::builder()
        .with_detectors(&[
            Box::new(OsResourceDetector),
            Box::new(ProcessResourceDetector),
            Box::new(HostResourceDetector::default()),
        ])
        .with_attributes([
            opentelemetry::KeyValue::new(SERVICE_NAME, env!("CARGO_PKG_NAME")),
            opentelemetry::KeyValue::new(SERVICE_VERSION, env!("CARGO_PKG_VERSION")),
        ])
        .build()
}
