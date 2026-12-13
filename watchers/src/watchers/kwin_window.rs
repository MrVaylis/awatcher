/*
 * This uses a hack with KWin scripts in order to receive the active window.
 * For the moment of writing, KWin doesn't implement the appropriate protocols to get a top level window.
 * Inspired by https://github.com/k0kubun/xremap/
 */
use super::{Candidate, Sample};
use crate::config::Config;
use anyhow::{anyhow, Context};
use async_trait::async_trait;
use std::env;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use tokio::sync::Mutex;
use zbus::interface;
use zbus::{conn::Builder as ConnectionBuilder, Connection};

const KWIN_SCRIPT_NAME: &str = "activity_watcher";
const KWIN_SCRIPT: &str = include_str!("kwin_window.js");

struct KWinScript {
    dbus_connection: Connection,
    cleanup_required: bool,
    mutation_in_flight: bool,
}

impl KWinScript {
    fn new(dbus_connection: Connection) -> Self {
        KWinScript {
            dbus_connection,
            cleanup_required: false,
            mutation_in_flight: false,
        }
    }

    async fn load(&mut self) -> anyhow::Result<()> {
        let mut file = tempfile::Builder::new()
            .prefix("awatcher-kwin-")
            .suffix(".js")
            .tempfile()?;
        file.write_all(KWIN_SCRIPT.as_bytes())?;
        file.flush()?;

        self.cleanup_required = true;
        self.mutation_in_flight = true;
        let number = self.get_registered_number(file.path()).await;
        self.mutation_in_flight = false;
        let number = number?;
        self.mutation_in_flight = true;
        let result = self.start(number).await;
        self.mutation_in_flight = false;
        result
    }

    async fn unload_stale(&mut self) -> anyhow::Result<()> {
        self.cleanup_required = true;
        self.mutation_in_flight = true;
        let result = self.unload().await;
        self.mutation_in_flight = false;
        result?;
        anyhow::ensure!(!self.is_loaded().await?, "KWin script is still loaded");
        self.cleanup_required = false;
        Ok(())
    }

    async fn cleanup(&mut self) -> anyhow::Result<()> {
        if !self.cleanup_required {
            return Ok(());
        }
        let unloaded = self.unload().await;
        let loaded = self.is_loaded().await?;
        if loaded {
            unloaded?;
            anyhow::bail!("KWin script is still loaded after cleanup");
        }
        self.cleanup_required = false;
        // Отменённый D-Bus вызов мог уже изменить состояние compositor.
        anyhow::ensure!(
            !self.mutation_in_flight,
            "KWin script mutation outcome is unknown"
        );
        Ok(())
    }

    async fn is_loaded(&self) -> anyhow::Result<bool> {
        self.dbus_connection
            .call_method(
                Some("org.kde.KWin"),
                "/Scripting",
                Some("org.kde.kwin.Scripting"),
                "isScriptLoaded",
                &KWIN_SCRIPT_NAME,
            )
            .await?
            .body()
            .deserialize()
            .map_err(std::convert::Into::into)
    }

    async fn get_registered_number(&self, path: &Path) -> anyhow::Result<i32> {
        let temp_path = path
            .to_str()
            .ok_or(anyhow!("Temporary file path is not valid"))?;

        self.dbus_connection
            .call_method(
                Some("org.kde.KWin"),
                "/Scripting",
                Some("org.kde.kwin.Scripting"),
                "loadScript",
                // since OsStr does not implement zvariant::Type, the temp-path must be valid utf-8
                &(temp_path, KWIN_SCRIPT_NAME),
            )
            .await?
            .body()
            .deserialize()
            .map_err(std::convert::Into::into)
    }

    async fn unload(&self) -> anyhow::Result<bool> {
        self.dbus_connection
            .call_method(
                Some("org.kde.KWin"),
                "/Scripting",
                Some("org.kde.kwin.Scripting"),
                "unloadScript",
                &KWIN_SCRIPT_NAME,
            )
            .await?
            .body()
            .deserialize()
            .map_err(std::convert::Into::into)
    }

    async fn start(&self, script_number: i32) -> anyhow::Result<()> {
        debug!("Starting KWin script {script_number}");

        let path = if self.get_major_version().await < 6 {
            format!("/{script_number}")
        } else {
            format!("/Scripting/Script{script_number}")
        };
        self.dbus_connection
            .call_method(
                Some("org.kde.KWin"),
                path,
                Some("org.kde.kwin.Script"),
                "run",
                &(),
            )
            .await
            .with_context(|| "Error on starting the script")?;
        Ok(())
    }

    async fn get_major_version(&self) -> i8 {
        if let Ok(version) = Self::get_major_version_from_env() {
            debug!("KWin version from KDE_SESSION_VERSION: {version}");

            version
        } else {
            self.get_major_version_from_dbus()
                .await
                .unwrap_or_else(|e| {
                    error!("Failed to get KWin version: {e}");
                    5
                })
        }
    }

    fn get_major_version_from_env() -> anyhow::Result<i8> {
        env::var("KDE_SESSION_VERSION")?
            .parse::<i8>()
            .map_err(std::convert::Into::into)
    }

    async fn get_major_version_from_dbus(&self) -> anyhow::Result<i8> {
        let support_information: String = self
            .dbus_connection
            .call_method(
                Some("org.kde.KWin"),
                "/KWin",
                Some("org.kde.KWin"),
                "supportInformation",
                &(),
            )
            .await?
            .body()
            .deserialize()?;

        // find a string like "KWin version: 5.27.8" and extract the version number from it:
        let version = support_information
            .lines()
            .find(|line| line.starts_with("KWin version: "))
            .ok_or(anyhow!("KWin version not found"))?
            .split_whitespace()
            .last()
            .ok_or(anyhow!("KWin version is invalid"))?;

        // Extract the major version number from the version number like "5.27.8":
        let major_version = version
            .split('.')
            .next()
            .ok_or(anyhow!("KWin version is invalid: {version}"))?
            .parse::<i8>()?;

        debug!("KWin version from DBus: {version}, major version: {major_version}");

        Ok(major_version)
    }
}

struct ActiveWindow {
    resource_class: String,
    caption: String,
}

struct ActiveWindowInterface {
    active_window: Arc<Mutex<Option<ActiveWindow>>>,
}

#[interface(name = "com._2e3s.Awatcher")]
impl ActiveWindowInterface {
    async fn notify_active_window(
        &mut self,
        caption: String,
        resource_class: String,
        resource_name: String,
    ) {
        let mut active_window = self.active_window.lock().await;
        if caption.is_empty() && resource_class.is_empty() && resource_name.is_empty() {
            *active_window = None;
        } else {
            *active_window = Some(ActiveWindow {
                caption,
                resource_class,
            });
        }
    }
}

struct KWinCandidate {
    active_window: Arc<Mutex<Option<ActiveWindow>>>,
    connection: Option<Connection>,
    script: Option<KWinScript>,
}

pub(super) fn candidate() -> Box<dyn Candidate> {
    Box::new(KWinCandidate {
        active_window: Arc::new(Mutex::new(None)),
        connection: None,
        script: None,
    })
}

#[async_trait]
impl Candidate for KWinCandidate {
    async fn open(&mut self, _: &Config, _: bool) -> anyhow::Result<()> {
        if env::var("WAYLAND_DISPLAY").is_err()
            && env::var_os("XDG_SESSION_TYPE").unwrap_or("".into()) == "x11"
        {
            return Err(anyhow!("X11 should be tried instead"));
        }
        let interface = ActiveWindowInterface {
            active_window: Arc::clone(&self.active_window),
        };
        let connection = ConnectionBuilder::session()?
            .name("com._2e3s.Awatcher")?
            .serve_at("/com/_2e3s/Awatcher", interface)?
            .build()
            .await?;
        self.script = Some(KWinScript::new(connection.clone()));
        self.connection = Some(connection);
        let script = self.script.as_mut().expect("script initialized");
        if script.is_loaded().await? {
            script.unload_stale().await?;
        }
        script.load().await
    }

    async fn capture(&mut self) -> anyhow::Result<Option<Sample>> {
        let script = self.script.as_ref().expect("opened candidate");
        anyhow::ensure!(script.is_loaded().await?, "KWin script is no longer loaded");
        let window = self.active_window.lock().await;
        Ok(window
            .as_ref()
            .map(|window| Sample::window(window.resource_class.clone(), window.caption.clone())))
    }

    async fn close(mut self: Box<Self>) -> anyhow::Result<()> {
        let cleanup = if let Some(mut script) = self.script.take() {
            script.cleanup().await
        } else {
            Ok(())
        };
        let connection = if let Some(connection) = self.connection.take() {
            connection.close().await.map_err(Into::into)
        } else {
            Ok(())
        };
        cleanup.and(connection)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn no_active_window_notification_clears_previous_sample() {
        let active_window = Arc::new(Mutex::new(None));
        let mut interface = ActiveWindowInterface {
            active_window: active_window.clone(),
        };
        interface
            .notify_active_window(
                "synthetic title".into(),
                "synthetic app".into(),
                "synthetic instance".into(),
            )
            .await;
        {
            let window = active_window.lock().await;
            let window = window.as_ref().unwrap();
            assert_eq!(window.caption, "synthetic title");
            assert_eq!(window.resource_class, "synthetic app");
        }
        interface
            .notify_active_window(String::new(), String::new(), String::new())
            .await;
        assert!(active_window.lock().await.is_none());
        interface
            .notify_active_window("next title".into(), "next app".into(), String::new())
            .await;
        let window = active_window.lock().await;
        assert_eq!(window.as_ref().unwrap().caption, "next title");
    }

    #[tokio::test]
    async fn unopened_candidate_can_be_closed_without_session_bus() {
        candidate().close().await.unwrap();
    }
}
