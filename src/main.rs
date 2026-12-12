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
use std::error::Error;
#[cfg(target_os = "linux")]
use std::sync::Arc;
#[cfg(target_os = "linux")]
use tokio::signal::unix::{signal, SignalKind};
#[cfg(all(target_os = "linux", feature = "bundle"))]
use tokio::sync::mpsc;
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
#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<(), Box<dyn Error>> {
    let config = config::from_cli()?;
    #[cfg(feature = "bundle")]
    let no_tray = config.no_tray;
    #[cfg(feature = "bundle")]
    let config_file = config.config_file;
    let config = config.watchers_config;
    let mut sigterm = signal(SignalKind::terminate())?;
    let mut sigint = signal(SignalKind::interrupt())?;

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
    let (shutdown_send, mut shutdown_recv) = mpsc::unbounded_channel();
    #[cfg(feature = "bundle")]
    let mut bundle_handle = tokio::spawn(bundle::run(
        config.host.clone(),
        config.port,
        config_file,
        no_tray,
        shutdown_send,
    ));

    let (stop, _) = watch::channel(false);
    let mut tasks = collectors::Collectors::new();
    #[cfg(feature = "bundle")]
    let mut bundle_finished = false;

    #[cfg(not(feature = "bundle"))]
    let result = {
        tokio::select!(
            biased;
            _ = sigterm.recv() => { warn!("Caught SIGTERM, shutting down..."); Ok(()) },
            _ = sigint.recv() => { warn!("Caught SIGINT, shutting down..."); Ok(()) },
            result = run_collectors(config, &mut tasks, &stop) => result,
        )
    };

    #[cfg(feature = "bundle")]
    let result = {
        tokio::select!(
            biased;
            _ = sigterm.recv() => { warn!("Caught SIGTERM, shutting down..."); Ok(()) },
            _ = sigint.recv() => { warn!("Caught SIGINT, shutting down..."); Ok(()) },
            Some(()) = shutdown_recv.recv() => Ok(()),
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

    let cleanup = tasks.stop(&stop, Duration::from_secs(10)).await;
    #[cfg(feature = "bundle")]
    if !bundle_finished {
        bundle_handle.abort();
        if let Err(error) = bundle_handle.await {
            if !error.is_cancelled() {
                error!("Bundled server task failed during shutdown");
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
