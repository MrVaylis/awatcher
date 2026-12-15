use anyhow::{anyhow, Result};
use aw_server::endpoints::{build_rocket, AssetResolver, ServerState};
use std::net::ToSocketAddrs;

pub async fn run(
    host: String,
    port: u16,
    mut stop: tokio::sync::watch::Receiver<bool>,
) -> Result<()> {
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
    let rocket = build_rocket(server_state, config).ignite().await?;
    let shutdown = rocket.shutdown();
    let launch = rocket.launch();
    tokio::pin!(launch);
    let result = tokio::select! {
        result = &mut launch => result,
        () = async { let _ = stop.wait_for(|requested| *requested).await; } => {
            shutdown.notify();
            launch.await
        }
    };
    result.map_err(|err| anyhow!("Bundled server failed: {err}"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeDelta, TimeZone, Utc};
    use std::{net::TcpListener, time::Duration};
    use watchers::{config::Config, ReportClient};

    async fn publisher(port: u16, root: std::path::PathBuf) -> Result<ReportClient> {
        ReportClient::new_with_queue_root(
            Config {
                port,
                host: "127.0.0.1".into(),
                api_key: None,
                native_profile_id: None,
                idle_timeout: TimeDelta::seconds(60),
                poll_time_idle: TimeDelta::seconds(3),
                poll_time_window: TimeDelta::seconds(7),
                no_server: false,
                filters: Vec::new(),
            },
            root,
        )
        .await
        .map_err(|error| anyhow!("{error}"))
    }

    #[tokio::test]
    async fn restarted_publisher_keeps_unobserved_gap_in_server_readback() -> Result<()> {
        // Только синтетическая БД в памяти и временный loopback-порт.
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let port = listener.local_addr()?.port();
        let device_id = format!("awatcher-test-{}-{port}", std::process::id());
        let datastore = aw_datastore::Datastore::new_in_memory(false);
        let state = ServerState::new(datastore, AssetResolver::new(None), device_id.clone());
        let config = aw_server::config::AWConfig {
            address: "127.0.0.1".into(),
            port,
            testing: true,
            ..Default::default()
        };
        let rocket = build_rocket(state, config).ignite().await?;
        let shutdown = rocket.shutdown();
        drop(listener);
        let mut server = tokio::spawn(async move { rocket.launch().await });

        let result = tokio::time::timeout(Duration::from_secs(20), async {
            let fixture = tempfile::tempdir()?;
            let root = fixture.path().join("outbox");
            let first = publisher(port, root.clone()).await?;
            first
                .client
                .wait_for_start()
                .await
                .map_err(|error| anyhow!("{error}"))?;
            // Проверяем идентичность сервера перед любыми мутациями.
            anyhow::ensure!(
                first.client.get_info().await?.device_id == device_id,
                "unexpected server identity"
            );
            let start = Utc.with_ymd_and_hms(2021, 3, 1, 13, 30, 0).unwrap();
            for offset in [0, 3] {
                first
                    .ping(false, start + TimeDelta::seconds(offset), TimeDelta::zero())
                    .await?;
            }
            drop(first);

            let resumed = publisher(port, root).await?;
            anyhow::ensure!(
                resumed.client.get_info().await?.device_id == device_id,
                "unexpected server identity after restart"
            );
            // Семь секунд без наблюдений меньше обычного AFK pulsetime (63 с).
            for offset in [10, 13] {
                resumed
                    .ping(false, start + TimeDelta::seconds(offset), TimeDelta::zero())
                    .await?;
            }
            let buckets = resumed.client.get_buckets().await?;
            let name = buckets
                .keys()
                .find(|name| name.starts_with("aw-watcher-afk_"))
                .ok_or_else(|| anyhow!("synthetic AFK bucket missing"))?;
            let mut events = resumed.client.get_events(name, None, None, None).await?;
            events.sort_by_key(|event| event.timestamp);
            anyhow::ensure!(
                events.len() == 2,
                "expected two disjoint events, got {events:?}"
            );
            for (event, offset) in events.iter().zip([0, 10]) {
                anyhow::ensure!(
                    event.timestamp == start + TimeDelta::seconds(offset),
                    "unexpected event start"
                );
                anyhow::ensure!(
                    event.duration == TimeDelta::seconds(3),
                    "unobserved gap was merged or observed interval was lost"
                );
            }
            Ok::<(), anyhow::Error>(())
        })
        .await;

        shutdown.notify();
        match tokio::time::timeout(Duration::from_secs(10), &mut server).await {
            Ok(joined) => {
                joined??;
            }
            Err(_) => {
                server.abort();
                let _ = server.await;
                return Err(anyhow!("synthetic server shutdown timeout"));
            }
        }
        result??;
        Ok(())
    }
}
