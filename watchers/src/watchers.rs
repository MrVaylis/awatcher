#[cfg(feature = "gnome")]
mod gnome_idle;
#[cfg(feature = "gnome")]
mod gnome_wayland;
#[cfg(feature = "gnome")]
mod gnome_window;
pub mod idle;
#[cfg(feature = "kwin_window")]
mod kwin_window;
mod lifecycle;
mod wl_connection;
mod wl_cosmic_toplevel_management;
mod wl_ext_idle_notify;
mod wl_foreign_toplevel_management;
mod wl_kwin_idle;
mod x11_connection;
mod x11_worker;

use crate::{config::Config, report_client::ReportClient};
use async_trait::async_trait;
use lifecycle::{Driver, Policy};
use std::{collections::HashMap, fmt::Display, sync::Arc};
use tokio::sync::watch;
use tokio::time::Duration;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WatcherType {
    Idle,
    ActiveWindow,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CollectorExit {
    NoUsableBackendAtStartup,
    Shutdown,
    UnexpectedStop,
    CleanupFailed,
}

impl WatcherType {
    fn sleep_time(&self, config: &Config) -> anyhow::Result<Duration> {
        match self {
            WatcherType::Idle => config.poll_time_idle.to_std(),
            WatcherType::ActiveWindow => config.poll_time_window.to_std(),
        }
        .map_err(Into::into)
    }
}

impl Display for WatcherType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WatcherType::Idle => write!(f, "idle"),
            WatcherType::ActiveWindow => write!(f, "active window"),
        }
    }
}

pub(crate) enum Sample {
    Idle(idle::Status),
    Window {
        app_id: String,
        title: String,
        extra: Option<HashMap<String, String>>,
    },
}

impl Sample {
    fn window(app_id: String, title: String) -> Self {
        Self::Window {
            app_id,
            title,
            extra: None,
        }
    }

    async fn publish(self, client: &ReportClient) -> anyhow::Result<()> {
        match self {
            Self::Idle(status) => client.handle_idle_status(status).await,
            Self::Window {
                app_id,
                title,
                extra,
            } => {
                client
                    .send_active_window_with_extra(&app_id, &title, extra)
                    .await
            }
        }
    }
}

#[async_trait]
pub(crate) trait Watcher: Send + 'static {
    async fn new(config: &Config) -> anyhow::Result<Self>
    where
        Self: Sized;
    async fn capture(&mut self) -> anyhow::Result<Option<Sample>>;
    fn recovered(&mut self) {}
}

#[async_trait]
pub(crate) trait Candidate: Send {
    async fn open(&mut self, config: &Config, recovering: bool) -> anyhow::Result<()>;
    async fn capture(&mut self) -> anyhow::Result<Option<Sample>>;
    async fn close(self: Box<Self>) -> anyhow::Result<()>;
}

struct SimpleCandidate<W>(Option<W>);

#[async_trait]
impl<W: Watcher> Candidate for SimpleCandidate<W> {
    async fn open(&mut self, config: &Config, recovering: bool) -> anyhow::Result<()> {
        let mut watcher = W::new(config).await?;
        if recovering {
            watcher.recovered();
        }
        self.0 = Some(watcher);
        Ok(())
    }

    async fn capture(&mut self) -> anyhow::Result<Option<Sample>> {
        self.0.as_mut().expect("opened candidate").capture().await
    }

    async fn close(self: Box<Self>) -> anyhow::Result<()> {
        Ok(())
    }
}

type Factory = (&'static str, fn() -> Box<dyn Candidate>);

fn simple<W: Watcher>() -> Box<dyn Candidate> {
    Box::new(SimpleCandidate::<W>(None))
}

fn factories(kind: WatcherType) -> Vec<Factory> {
    match kind {
        WatcherType::Idle => vec![
            (
                "Wayland idle (ext-idle-notify-v1)",
                simple::<wl_ext_idle_notify::IdleWatcher>,
            ),
            ("Wayland idle (KDE)", simple::<wl_kwin_idle::IdleWatcher>),
            ("X11 idle (screensaver)", x11_worker::idle_candidate),
            #[cfg(feature = "gnome")]
            (
                "Gnome idle (Mutter/IdleMonitor)",
                simple::<gnome_idle::IdleWatcher>,
            ),
        ],
        WatcherType::ActiveWindow => vec![
            (
                "Wayland window (wlr-foreign-toplevel-management-unstable-v1)",
                simple::<wl_foreign_toplevel_management::WindowWatcher>,
            ),
            (
                "Cosmic Wayland window",
                simple::<wl_cosmic_toplevel_management::WindowWatcher>,
            ),
            #[cfg(feature = "kwin_window")]
            ("KWin window (script)", kwin_window::candidate),
            #[cfg(feature = "gnome")]
            (
                "Gnome window (extension)",
                simple::<gnome_window::WindowWatcher>,
            ),
            ("X11 window", x11_worker::window_candidate),
        ],
    }
}

struct DesktopDriver {
    client: Arc<ReportClient>,
    factories: Vec<Factory>,
    kind: WatcherType,
}

struct Selected {
    name: &'static str,
    candidate: Box<dyn Candidate>,
}

#[async_trait]
impl Driver for DesktopDriver {
    type Backend = Selected;
    type Sample = Sample;

    fn candidates(&self) -> usize {
        self.factories.len()
    }

    fn build(&mut self, index: usize) -> Selected {
        let (name, factory) = self.factories[index];
        Selected {
            name,
            candidate: factory(),
        }
    }

    async fn open(&mut self, backend: &mut Selected, recovering: bool) -> anyhow::Result<()> {
        backend
            .candidate
            .open(&self.client.config, recovering)
            .await?;
        info!("Selected {} watcher: {}", self.kind, backend.name);
        Ok(())
    }

    async fn capture(&mut self, backend: &mut Selected) -> anyhow::Result<Option<Sample>> {
        backend.candidate.capture().await
    }

    async fn publish(&mut self, sample: Sample) -> anyhow::Result<()> {
        sample.publish(&self.client).await
    }

    async fn close(&mut self, backend: Selected) -> anyhow::Result<()> {
        backend.candidate.close().await
    }
}

pub async fn run_first_supported(
    client: Arc<ReportClient>,
    watcher_type: &WatcherType,
    stop: watch::Receiver<bool>,
) -> CollectorExit {
    let Ok(poll) = watcher_type.sleep_time(&client.config) else {
        error!("Invalid polling period for {watcher_type}");
        return CollectorExit::UnexpectedStop;
    };
    let mut driver = DesktopDriver {
        client,
        factories: factories(*watcher_type),
        kind: *watcher_type,
    };
    lifecycle::run(&mut driver, stop, Policy::new(poll)).await
}
