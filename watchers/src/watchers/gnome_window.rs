use crate::config::Config;
use anyhow::Context;
use async_trait::async_trait;
use serde::Deserialize;
use zbus::Connection;

use super::{gnome_wayland::load_watcher, Sample, Watcher};

pub struct WindowWatcher {
    dbus_connection: Connection,
}

#[derive(Deserialize)]
struct WindowData {
    title: String,
    wm_class: String,
}

impl WindowWatcher {
    async fn get_window_data(&self) -> anyhow::Result<Option<WindowData>> {
        let call_response = self
            .dbus_connection
            .call_method(
                Some("org.gnome.Shell"),
                "/org/gnome/shell/extensions/FocusedWindow",
                Some("org.gnome.shell.extensions.FocusedWindow"),
                "Get",
                &(),
            )
            .await;

        match call_response {
            Ok(json) => {
                let json: String = json
                    .body()
                    .deserialize()
                    .with_context(|| "DBus interface cannot be parsed as string")?;
                if json == "{}" {
                    trace!("No window is active (empty JSON)");
                    return Ok(None);
                }
                serde_json::from_str(&json)
                    .map(Some)
                    .context("FocusedWindow extension returned invalid JSON")
            }
            Err(e) => {
                if e.to_string().contains("No window in focus") {
                    trace!("No window is active");
                    Ok(None)
                } else {
                    Err(e.into())
                }
            }
        }
    }
}

#[async_trait]
impl Watcher for WindowWatcher {
    async fn new(_: &Config) -> anyhow::Result<Self> {
        load_watcher(|| async move {
            let watcher = Self {
                dbus_connection: Connection::session().await?,
            };
            watcher.get_window_data().await?;

            Ok(watcher)
        })
        .await
    }

    async fn capture(&mut self) -> anyhow::Result<Option<Sample>> {
        Ok(self
            .get_window_data()
            .await?
            .map(|data| Sample::window(data.wm_class, data.title)))
    }
}
