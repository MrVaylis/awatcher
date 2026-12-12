#![warn(clippy::pedantic)]
#![allow(clippy::module_name_repetitions)]

#[cfg(target_os = "linux")]
#[macro_use]
extern crate log;

#[cfg(all(target_os = "linux", feature = "bundle"))]
mod bundle;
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
use tokio::task::JoinSet;
#[cfg(target_os = "linux")]
use watchers::{run_first_supported, ReportClient, WatcherType};

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("awatcher: Linux collectors are unsupported on this platform. On Windows use the interactive aw-agent.");
    std::process::ExitCode::FAILURE
}

#[cfg(target_os = "linux")]
async fn run_collectors(client: Arc<ReportClient>) -> Result<(), Box<dyn Error>> {
    let mut tasks = JoinSet::new();
    for kind in [WatcherType::Idle, WatcherType::ActiveWindow] {
        let client = Arc::clone(&client);
        tasks.spawn(async move {
            let supported = run_first_supported(client, &kind).await;
            (kind, supported)
        });
    }

    while let Some(result) = tasks.join_next().await {
        let (kind, supported) = result?;
        if supported {
            return Err(format!("{kind} watcher stopped unexpectedly").into());
        }
        warn!("No supported backend for {kind}");
    }
    Err("No supported idle or active window backend".into())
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
    let bundle_handle = tokio::spawn(bundle::run(
        config.host.clone(),
        config.port,
        config_file,
        no_tray,
        shutdown_send,
    ));

    let client = Arc::new(ReportClient::new(config).await?);

    let collectors = run_collectors(client);
    let sigterm = async {
        signal(SignalKind::terminate()).unwrap().recv().await;
        warn!("Caught SIGTERM, shutting down...");
    };
    let sigint = async {
        signal(SignalKind::interrupt()).unwrap().recv().await;
        warn!("Caught SIGINT, shutting down...");
    };

    #[cfg(not(feature = "bundle"))]
    {
        tokio::select!(
            result = collectors => result,
            () = sigterm => Ok(()),
            () = sigint => Ok(()),
        )
    }

    #[cfg(feature = "bundle")]
    {
        tokio::select!(
            result = bundle_handle => {
                result??;
                Ok(())
            },
            result = collectors => result,
            () = sigterm => Ok(()),
            () = sigint => Ok(()),
            Some(()) = shutdown_recv.recv() => Ok(()),
        )
    }
}
