use anyhow::{anyhow, Result};
use aw_server::endpoints::{build_rocket, AssetResolver, ServerState};
use std::net::ToSocketAddrs;

pub async fn run(host: String, port: u16) -> Result<()> {
    let profile = "default";
    let db_path = aw_server::dirs::db_path(profile)
        .map_err(|()| anyhow!("DB path is not found"))?
        .into_os_string()
        .into_string()
        .map_err(|_| anyhow!("DB path is not valid UTF-8"))?;
    let mut config = aw_server::config::create_config(profile, None);

    let address = (host.as_str(), port)
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| anyhow!("No address for the configured server host"))?;

    info!("Starting server on {address}");
    config.address = address.ip().to_string();
    config.port = address.port();

    let datastore = aw_datastore::Datastore::new(db_path, false);
    datastore
        .get_buckets()
        .map_err(|err| anyhow!("Datastore initialization failed: {err:?}"))?;
    let device_id = aw_server::device_id::get_device_id();
    let server_state = ServerState::new(datastore, AssetResolver::new(None), device_id);
    build_rocket(server_state, config)
        .launch()
        .await
        .map_err(|err| anyhow!("Bundled server failed: {err}"))?;
    Ok(())
}
