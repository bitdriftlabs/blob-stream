//! Shared startup, serving, and shutdown for standalone and hosted brokers.

use crate::config::{broker_log_config, load_runtime_config};
use crate::grpc::make_broker_router;
use crate::metrics::BrokerMetrics;
use crate::read::blob_cache::{BlobCache, BlobCacheConfig};
use crate::read::metadata_cache::{MetadataCache, MetadataCacheConfig};
use crate::storage::build_runtime_blob_store;
use crate::write::memory_pressure::MemoryPressureController;
use crate::write::{RuntimeWriteEngineBuilder, build_runtime_metadata_store};
use anyhow::{Context, Result};
use axum::Router;
use bd_log::LogConfig;
use bd_panic::PanicType;
use bd_runtime_config::feature_flags::FeatureFlagsWatch;
use bd_runtime_config::loader::Stats;
use bd_server_stats::stats::Collector;
use bd_shutdown::{ComponentShutdownTrigger, real_graceful_shutdown};
use blob_stream_metadata_store::DynamoCapacityMetrics;
use log::{error, info};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

/// Runs the broker with a host-supplied observability setup. The extra router is merged
/// with the broker's normal HTTP routes, and the same collector serves `/metrics`.
pub fn run(
  config_path: &Path,
  configure_observability: impl AsyncFnOnce(
    LogConfig,
    Collector,
    Option<FeatureFlagsWatch>,
  ) -> Result<(LogConfig, Router)>,
) -> Result<()> {
  bd_panic::default(PanicType::ForceAbort);
  bd_log::SwapLogger::initialize();

  let runtime = bd_rt::new_runtime()?;
  let result = runtime.block_on(serve(config_path, configure_observability));
  if let Err(error) = bd_log::SwapLogger::shutdown() {
    error!("broker trace exporter shutdown failed: {error}");
  }
  result
}

async fn serve(
  config_path: &Path,
  configure_observability: impl AsyncFnOnce(
    LogConfig,
    Collector,
    Option<FeatureFlagsWatch>,
  ) -> Result<(LogConfig, Router)>,
) -> Result<()> {
  let config = load_runtime_config(config_path)?;
  let broker_config = config
    .broker
    .as_ref()
    .context("runtime config missing broker config")?;
  let bind_addr = broker_config.bind_addr.to_string();
  let bind_addr = bind_addr.trim().to_string();
  let addr: SocketAddr = bind_addr
    .parse()
    .with_context(|| format!("invalid broker.bind_addr: {bind_addr}"))?;

  let metrics = BrokerMetrics::new();
  let metrics_scope = metrics.scope();
  let feature_flags = broker_config
    .feature_flags
    .as_ref()
    .map(|feature_flags| {
      bd_runtime_config::feature_flags::new_memory_feature_flags_loader(
        &feature_flags.dir,
        &feature_flags.file,
        Stats::new(&metrics_scope.scope("feature_flags_loader")),
      )
    })
    .transpose()?;
  let feature_flags_watch = feature_flags
    .as_ref()
    .map(|feature_flags| feature_flags.snapshot_watch());
  let (log_config, extra_routes) = configure_observability(
    broker_log_config(broker_config)?,
    metrics.collector().clone(),
    feature_flags_watch.clone(),
  )
  .await?;
  bd_log::SwapLogger::initialize_with_config(&log_config)?;
  let config_text = protobuf::text_format::print_to_string_pretty(&config);
  info!("broker starting with config:\n{config_text}");

  let broker_shutdown_trigger = ComponentShutdownTrigger::default();
  let dynamo_capacity_metrics = DynamoCapacityMetrics::new(&metrics_scope.scope("dynamo"));
  let metadata_store = build_runtime_metadata_store(
    &config,
    dynamo_capacity_metrics.clone(),
    feature_flags_watch.clone(),
  )
  .await?;
  let broker_blob_store = build_runtime_blob_store(&config).await?;
  let metadata_cache_config =
    MetadataCacheConfig::from_runtime_config(&config, feature_flags_watch.as_ref())?;
  let metadata_cache = MetadataCache::new_with_metrics(
    Arc::clone(&metadata_store),
    metadata_cache_config,
    feature_flags_watch.clone(),
    &broker_shutdown_trigger.make_handle(),
    &metrics_scope,
  );
  let memory_pressure =
    MemoryPressureController::new(&broker_shutdown_trigger.make_handle(), &metrics_scope);
  let blob_cache = Arc::new(BlobCache::new(
    Arc::clone(&broker_blob_store.blob_store),
    BlobCacheConfig::from_broker_config(broker_config, feature_flags_watch.as_ref())?,
    Arc::clone(&memory_pressure),
    &metrics_scope,
  ));
  let write_engine = RuntimeWriteEngineBuilder::new(
    &config,
    metadata_store,
    dynamo_capacity_metrics,
    broker_shutdown_trigger.make_handle(),
    &metrics_scope,
    feature_flags_watch,
  )
  .blob_store(broker_blob_store.blob_store, broker_blob_store.prefix)
  .admission(memory_pressure)
  .build()
  .await?;
  let listener = tokio::net::TcpListener::bind(addr).await?;
  info!("broker listening: bind_addr={addr}, metrics_path=/metrics, log_path=/admin/log");

  let listener_shutdown_trigger = ComponentShutdownTrigger::default();
  let mut listener_shutdown = listener_shutdown_trigger.make_shutdown();
  let server = tokio::spawn(async move {
    axum::serve(
      listener,
      make_broker_router(write_engine, metadata_cache, blob_cache, &metrics).merge(extra_routes),
    )
    .with_graceful_shutdown(async move { listener_shutdown.cancelled().await })
    .await
  });

  real_graceful_shutdown().await;
  info!("broker stopping listener and draining active requests");
  listener_shutdown_trigger.shutdown().await;
  server.await??;

  info!("broker draining writes and releasing producer leases");
  broker_shutdown_trigger.shutdown().await;
  if let Some(feature_flags) = feature_flags {
    feature_flags.shutdown().await;
  }
  info!("broker shutdown complete");
  Ok(())
}
