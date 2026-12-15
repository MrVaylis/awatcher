mod menu;
mod modules;
mod server;

use crate::shutdown::ShutdownHandle;
pub use menu::Tray;
use std::path::PathBuf;
use tokio::sync::watch;

pub async fn run(
    host: String,
    port: u16,
    config_file: PathBuf,
    no_tray: bool,
    shutdown: ShutdownHandle,
    stop: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let manager = modules::Manager::new(
        &std::env::var("PATH").unwrap_or_default(),
        config_file.parent().unwrap(),
    );

    if !no_tray {
        let tray = Tray::new(host.clone(), port, config_file, shutdown, manager);
        let service = ksni::TrayService::new(tray);
        service.spawn();
    }

    server::run(host, port, stop).await
}
