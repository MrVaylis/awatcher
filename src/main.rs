#![warn(clippy::pedantic)]
#![allow(clippy::module_name_repetitions)]

#[cfg(target_os = "linux")]
#[macro_use]
extern crate log;

#[cfg(all(target_os = "linux", feature = "bundle"))]
mod bundle;
#[cfg(target_os = "linux")]
mod collectors;
#[cfg(target_os = "linux")]
mod config;
#[cfg(target_os = "linux")]
mod shutdown;

#[cfg(target_os = "linux")]
use std::error::Error;
#[cfg(target_os = "linux")]
use std::sync::Arc;
#[cfg(target_os = "linux")]
use tokio::{sync::watch, time::Duration};
#[cfg(target_os = "linux")]
use watchers::{run_first_supported, ReportClient, WatcherType};

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("awatcher: Linux collectors are unsupported on this platform. On Windows use the interactive aw-agent.");
    std::process::ExitCode::FAILURE
}

#[cfg(target_os = "linux")]
async fn run_collectors(
    config: watchers::config::Config,
    tasks: &mut collectors::Collectors,
    stop: &watch::Sender<bool>,
) -> Result<(), Box<dyn Error>> {
    let client = Arc::new(ReportClient::new(config).await?);
    for kind in [WatcherType::Idle, WatcherType::ActiveWindow] {
        let client = Arc::clone(&client);
        let stop = stop.subscribe();
        tasks.spawn(kind, async move {
            run_first_supported(client, &kind, stop).await
        });
    }
    tasks.wait().await.map_err(Into::into)
}

#[cfg(target_os = "linux")]
fn main() -> anyhow::Result<(), Box<dyn Error>> {
    let watchdog = shutdown::ShutdownWatchdog::start()?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let result = runtime.block_on(run(&watchdog));
    watchdog.handle().request();
    runtime.shutdown_timeout(Duration::from_secs(1));
    watchdog.finish();
    result
}

#[cfg(target_os = "linux")]
async fn run(watchdog: &shutdown::ShutdownWatchdog) -> anyhow::Result<(), Box<dyn Error>> {
    let config = config::from_cli()?;
    #[cfg(feature = "bundle")]
    let no_tray = config.no_tray;
    #[cfg(feature = "bundle")]
    let config_file = config.config_file;
    let config = config.watchers_config;
    let mut shutdown_requested = watchdog.subscribe();

    if config.no_server {
        warn!(
            "Not sending to server {}:{}",
            config.client_host(),
            config.port
        );
    } else {
        info!("Sending to server {}:{}", config.client_host(), config.port);
    }
    info!(
        "Idle timeout: {} seconds",
        config.idle_timeout.num_seconds()
    );
    info!(
        "Idle polling period: {} seconds",
        config.poll_time_idle.num_seconds()
    );
    info!(
        "Window polling period: {} seconds",
        config.poll_time_window.num_seconds()
    );
    #[cfg(feature = "bundle")]
    let (bundle_stop, bundle_stop_rx) = watch::channel(false);
    #[cfg(feature = "bundle")]
    let mut bundle_handle = tokio::spawn(bundle::run(
        config.host.clone(),
        config.port,
        config_file,
        no_tray,
        watchdog.handle(),
        bundle_stop_rx,
    ));

    let (stop, _) = watch::channel(false);
    let mut tasks = collectors::Collectors::new();
    #[cfg(feature = "bundle")]
    let mut bundle_finished = false;

    #[cfg(not(feature = "bundle"))]
    let result = {
        tokio::select!(
            biased;
            _ = shutdown_requested.wait_for(|requested| *requested) => { warn!("Shutdown requested"); Ok(()) },
            result = run_collectors(config, &mut tasks, &stop) => result,
        )
    };

    #[cfg(feature = "bundle")]
    let result = {
        tokio::select!(
            biased;
            _ = shutdown_requested.wait_for(|requested| *requested) => { warn!("Shutdown requested"); Ok(()) },
            result = &mut bundle_handle => {
                bundle_finished = true;
                match result {
                    Ok(result) => result.map_err(Into::into),
                    Err(error) => Err(error.into()),
                }
            },
            result = run_collectors(config, &mut tasks, &stop) => result,
        )
    };

    watchdog.handle().request();
    let cleanup = tasks.stop(&stop, Duration::from_secs(8)).await;
    #[cfg(feature = "bundle")]
    if !bundle_finished {
        bundle_stop.send_replace(true);
        match tokio::time::timeout(Duration::from_secs(4), &mut bundle_handle).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(error))) => {
                error!("Bundled server failed during shutdown: {error}");
                result?;
                return Err(error.into());
            }
            Ok(Err(error)) => {
                error!("Bundled server task failed during shutdown: {error}");
                result?;
                return Err(error.into());
            }
            Err(_) => {
                error!("Bundled server shutdown deadline exceeded");
                bundle_handle.abort();
                let _ = tokio::time::timeout(Duration::from_secs(1), &mut bundle_handle).await;
                result?;
                return Err(anyhow::anyhow!("Bundled server shutdown required abort").into());
            }
        }
    }
    if let Err(error) = cleanup {
        error!("Collector cleanup: {error}");
        result?;
        return Err(error.into());
    }
    result
}
