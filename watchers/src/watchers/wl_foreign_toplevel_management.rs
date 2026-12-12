use super::wl_connection::WlEventConnection;
use super::{wl_connection::subscribe_state, Sample, Watcher};
use crate::config::Config;
use anyhow::anyhow;
use async_trait::async_trait;
use std::collections::HashMap;
use wayland_client::{
    event_created_child, globals::GlobalListContents, protocol::wl_registry, Connection, Dispatch,
    Proxy, QueueHandle,
};
use wayland_protocols_wlr::foreign_toplevel::v1::client::zwlr_foreign_toplevel_handle_v1::{
    Event as HandleEvent, State as HandleState, ZwlrForeignToplevelHandleV1,
};
use wayland_protocols_wlr::foreign_toplevel::v1::client::zwlr_foreign_toplevel_manager_v1::{
    Event as ManagerEvent, ZwlrForeignToplevelManagerV1, EVT_TOPLEVEL_OPCODE,
};

struct WindowData {
    app_id: Option<String>,
    title: Option<String>,
}

super::wl_connection::subscribe_sync!(ToplevelState);

struct ToplevelState {
    windows: HashMap<String, WindowData>,
    current_window_id: Option<String>,
    finished: bool,
}

impl ToplevelState {
    fn new() -> Self {
        Self {
            windows: HashMap::new(),
            current_window_id: None,
            finished: false,
        }
    }
}

impl Dispatch<ZwlrForeignToplevelManagerV1, ()> for ToplevelState {
    fn event(
        state: &mut Self,
        _: &ZwlrForeignToplevelManagerV1,
        event: <ZwlrForeignToplevelManagerV1 as Proxy>::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        match event {
            ManagerEvent::Toplevel { toplevel } => {
                let id = toplevel.id().to_string();
                debug!("Toplevel handle is received {}", id);
                state.windows.insert(
                    id,
                    WindowData {
                        app_id: None,
                        title: None,
                    },
                );
            }
            ManagerEvent::Finished => {
                state.finished = true;
                state.current_window_id = None;
            }
            _ => (),
        };
    }

    event_created_child!(ToplevelState, ZwlrForeignToplevelManagerV1, [
        EVT_TOPLEVEL_OPCODE => (ZwlrForeignToplevelHandleV1, ()),
    ]);
}

impl Dispatch<ZwlrForeignToplevelHandleV1, ()> for ToplevelState {
    fn event(
        toplevel_state: &mut Self,
        handle: &ZwlrForeignToplevelHandleV1,
        event: <ZwlrForeignToplevelHandleV1 as Proxy>::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        let id = handle.id().to_string();
        let window = toplevel_state.windows.get_mut(&id);
        if let Some(window) = window {
            match event {
                HandleEvent::Title { title } => {
                    trace!("Title is changed for {id}: {title}");
                    window.title = Some(title);
                }
                HandleEvent::AppId { app_id } => {
                    trace!("App ID is changed for {id}: {app_id}");
                    window.app_id = Some(app_id);
                }
                HandleEvent::State { state } => {
                    trace!("State is changed for {id}: {state:?}");
                    if state.contains(&(HandleState::Activated as u8)) {
                        trace!("Window is activated: {id}");
                        toplevel_state.current_window_id = Some(id);
                    } else if toplevel_state.current_window_id.as_deref() == Some(&id) {
                        toplevel_state.current_window_id = None;
                    }
                }
                HandleEvent::Done => trace!("Done: {id}"),
                HandleEvent::Closed => {
                    trace!("Window is closed: {id}");
                    if toplevel_state.windows.remove(&id).is_none() {
                        warn!("Window is already removed: {id}");
                    }
                    if toplevel_state.current_window_id.as_deref() == Some(&id) {
                        toplevel_state.current_window_id = None;
                    }
                }
                _ => (),
            };
        } else {
            error!("Window is not found: {id}");
        }
    }
}

subscribe_state!(wl_registry::WlRegistry, GlobalListContents, ToplevelState);
subscribe_state!(wl_registry::WlRegistry, (), ToplevelState);

pub struct WindowWatcher {
    connection: WlEventConnection<ToplevelState>,
    toplevel_state: ToplevelState,
}

#[async_trait]
impl Watcher for WindowWatcher {
    async fn new(_: &Config) -> anyhow::Result<Self> {
        let mut connection: WlEventConnection<ToplevelState> = WlEventConnection::connect().await?;
        connection.get_foreign_toplevel_manager()?;

        let mut toplevel_state = ToplevelState::new();

        connection.roundtrip(&mut toplevel_state).await?;
        anyhow::ensure!(!toplevel_state.finished, "Toplevel manager is finished");

        Ok(Self {
            connection,
            toplevel_state,
        })
    }

    async fn capture(&mut self) -> anyhow::Result<Option<Sample>> {
        self.connection
            .roundtrip(&mut self.toplevel_state)
            .await
            .map_err(|e| anyhow!("Event queue is not processed: {e}"))?;

        anyhow::ensure!(
            !self.toplevel_state.finished,
            "Toplevel manager is finished"
        );
        Ok(self
            .toplevel_state
            .current_window_id
            .as_ref()
            .and_then(|id| self.toplevel_state.windows.get(id))
            .and_then(|window| {
                Some(Sample::window(
                    window.app_id.clone()?,
                    window.title.clone()?,
                ))
            }))
    }
}
