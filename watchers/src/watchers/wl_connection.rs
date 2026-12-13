use anyhow::{anyhow, Context};
use std::{
    cell::RefCell,
    env,
    io::ErrorKind,
    ops::RangeInclusive,
    os::fd::OwnedFd,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};
use tokio::{io::unix::AsyncFd, net::UnixStream};
use wayland_client::{
    backend::WaylandError,
    globals::Global,
    protocol::{wl_callback, wl_registry, wl_seat::WlSeat},
    Connection, Dispatch, EventQueue, Proxy, QueueHandle,
};

use cctk::cosmic_protocols::toplevel_info::v1::client::zcosmic_toplevel_info_v1::ZcosmicToplevelInfoV1;
use wayland_protocols::ext::foreign_toplevel_list::v1::client::ext_foreign_toplevel_list_v1::ExtForeignToplevelListV1;
use wayland_protocols::ext::idle_notify::v1::client::{
    ext_idle_notification_v1::ExtIdleNotificationV1, ext_idle_notifier_v1::ExtIdleNotifierV1,
};
use wayland_protocols_plasma::idle::client::{
    org_kde_kwin_idle::OrgKdeKwinIdle, org_kde_kwin_idle_timeout::OrgKdeKwinIdleTimeout,
};
use wayland_protocols_wlr::foreign_toplevel::v1::client::zwlr_foreign_toplevel_manager_v1::ZwlrForeignToplevelManagerV1;

macro_rules! subscribe_state {
    ($struct_name:ty, $data_name:ty, $state:ty) => {
        impl Dispatch<$struct_name, $data_name> for $state {
            fn event(
                _: &mut Self,
                _: &$struct_name,
                _: <$struct_name as Proxy>::Event,
                _: &$data_name,
                _: &Connection,
                _: &QueueHandle<Self>,
            ) {
            }
        }
    };
}
pub(crate) use subscribe_state;

macro_rules! subscribe_sync {
    ($state:ty) => {
        impl
            wayland_client::Dispatch<
                wayland_client::protocol::wl_callback::WlCallback,
                std::sync::Arc<std::sync::atomic::AtomicBool>,
            > for $state
        {
            fn event(
                _: &mut Self,
                _: &wayland_client::protocol::wl_callback::WlCallback,
                _: wayland_client::protocol::wl_callback::Event,
                done: &std::sync::Arc<std::sync::atomic::AtomicBool>,
                _: &wayland_client::Connection,
                _: &wayland_client::QueueHandle<Self>,
            ) {
                done.store(true, std::sync::atomic::Ordering::Release);
            }
        }
    };
}
pub(crate) use subscribe_sync;

#[derive(Default)]
struct RegistryState {
    globals: Vec<Global>,
}

subscribe_sync!(RegistryState);

impl Dispatch<wl_registry::WlRegistry, ()> for RegistryState {
    fn event(
        state: &mut Self,
        _: &wl_registry::WlRegistry,
        event: wl_registry::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        match event {
            wl_registry::Event::Global {
                name,
                interface,
                version,
            } => state.globals.push(Global {
                name,
                interface,
                version,
            }),
            wl_registry::Event::GlobalRemove { name } => {
                state.globals.retain(|global| global.name != name)
            }
            _ => {}
        }
    }
}

struct GlobalList {
    registry: wl_registry::WlRegistry,
    queue: EventQueue<RegistryState>,
    state: RegistryState,
    bound: RefCell<Vec<u32>>,
}

impl GlobalList {
    fn bind<I, T, U>(
        &self,
        qh: &QueueHandle<T>,
        versions: RangeInclusive<u32>,
        data: U,
    ) -> anyhow::Result<I>
    where
        I: Proxy + 'static,
        T: Dispatch<I, U> + 'static,
        U: Send + Sync + 'static,
    {
        let global = self
            .state
            .globals
            .iter()
            .find(|global| {
                global.interface == I::interface().name && global.version >= *versions.start()
            })
            .ok_or_else(|| anyhow!("Wayland global {} unavailable", I::interface().name))?;
        self.bound.borrow_mut().push(global.name);
        Ok(self
            .registry
            .bind(global.name, global.version.min(*versions.end()), qh, data))
    }

    fn update(&mut self) -> anyhow::Result<()> {
        self.queue.dispatch_pending(&mut self.state)?;
        if self
            .bound
            .get_mut()
            .iter()
            .any(|name| !self.state.globals.iter().any(|global| global.name == *name))
        {
            anyhow::bail!("A bound Wayland global was removed");
        }
        Ok(())
    }
}

async fn connect_async() -> anyhow::Result<Connection> {
    if env::var_os("WAYLAND_SOCKET").is_some() {
        // The inherited descriptor is already connected; no socket connect or roundtrip here.
        return Connection::connect_to_env().context("Unable to use inherited Wayland socket");
    }
    let display =
        PathBuf::from(env::var_os("WAYLAND_DISPLAY").context("WAYLAND_DISPLAY is missing")?);
    let path = if display.is_absolute() {
        display
    } else {
        let runtime =
            PathBuf::from(env::var_os("XDG_RUNTIME_DIR").context("XDG_RUNTIME_DIR is missing")?);
        anyhow::ensure!(runtime.is_absolute(), "XDG_RUNTIME_DIR must be absolute");
        runtime.join(display)
    };
    let stream = UnixStream::connect(path)
        .await
        .context("Unable to connect to Wayland compositor")?;
    Ok(Connection::from_socket(stream.into_std()?)?)
}

fn would_block(error: &WaylandError) -> bool {
    matches!(error, WaylandError::Io(error) if error.kind() == ErrorKind::WouldBlock)
}

async fn roundtrip_async<T>(
    connection: &Connection,
    fd: &AsyncFd<OwnedFd>,
    queue: &mut EventQueue<T>,
    state: &mut T,
) -> anyhow::Result<()>
where
    T: Dispatch<wl_callback::WlCallback, Arc<AtomicBool>> + 'static,
{
    let done = Arc::new(AtomicBool::new(false));
    connection.display().sync(&queue.handle(), done.clone());
    loop {
        queue.dispatch_pending(state)?;
        if done.load(Ordering::Acquire) {
            return Ok(());
        }
        loop {
            match connection.flush() {
                Ok(()) => break,
                Err(error) if would_block(&error) => {
                    let mut ready = fd.writable().await?;
                    ready.clear_ready();
                }
                Err(error) => return Err(error.into()),
            }
        }
        // Never hold a read guard over an await; an abandoned guard would
        // otherwise interfere with another queue reading the connection.
        let read = connection.prepare_read().map(|guard| guard.read());
        match read {
            Some(Ok(_)) => {}
            Some(Err(error)) if would_block(&error) => {
                let mut ready = fd.readable().await?;
                ready.clear_ready();
            }
            Some(Err(error)) => return Err(error.into()),
            None => {
                connection.backend().dispatch_inner_queue()?;
            }
        }
        tokio::task::yield_now().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{Read, Write},
        os::unix::net::UnixStream as StdUnixStream,
        time::Duration,
    };

    fn read_sync_request(peer: &mut StdUnixStream) -> u32 {
        let mut request = [0u8; 12];
        peer.read_exact(&mut request).unwrap();
        assert_eq!(u32::from_ne_bytes(request[0..4].try_into().unwrap()), 1);
        assert_eq!(
            u32::from_ne_bytes(request[4..8].try_into().unwrap()),
            12 << 16
        );
        u32::from_ne_bytes(request[8..12].try_into().unwrap())
    }

    fn reply_to_sync(peer: &mut StdUnixStream, callback: u32) {
        // wl_callback.done, затем wl_display.delete_id.
        let response = [callback, 12 << 16, 0, 1, (12 << 16) | 1, callback];
        for value in response {
            peer.write_all(&value.to_ne_bytes()).unwrap();
        }
    }

    #[test]
    fn removal_of_bound_global_is_backend_failure() {
        let (socket, _peer) = StdUnixStream::pair().unwrap();
        let connection = Connection::from_socket(socket).unwrap();
        let queue = connection.new_event_queue::<RegistryState>();
        let handle = queue.handle();
        let registry = connection.display().get_registry(&handle, ());
        let mut state = RegistryState::default();
        for name in [7, 8] {
            <RegistryState as Dispatch<wl_registry::WlRegistry, ()>>::event(
                &mut state,
                &registry,
                wl_registry::Event::Global {
                    name,
                    interface: "synthetic_global".into(),
                    version: 1,
                },
                &(),
                &connection,
                &handle,
            );
        }
        let mut globals = GlobalList {
            registry,
            queue,
            state,
            bound: RefCell::new(vec![7]),
        };
        <RegistryState as Dispatch<wl_registry::WlRegistry, ()>>::event(
            &mut globals.state,
            &globals.registry,
            wl_registry::Event::GlobalRemove { name: 8 },
            &(),
            &connection,
            &handle,
        );
        globals.update().unwrap();
        <RegistryState as Dispatch<wl_registry::WlRegistry, ()>>::event(
            &mut globals.state,
            &globals.registry,
            wl_registry::Event::GlobalRemove { name: 7 },
            &(),
            &connection,
            &handle,
        );
        assert_eq!(
            globals.update().unwrap_err().to_string(),
            "A bound Wayland global was removed"
        );
    }

    #[tokio::test]
    async fn stalled_wayland_roundtrip_does_not_block_runtime() {
        let (socket, mut peer) = StdUnixStream::pair().unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let server = std::thread::spawn(move || {
            let callback = read_sync_request(&mut peer);
            seen_tx.send(callback).unwrap();
            // Независимый watchdog закрывает синтетический сокет и освобождает
            // чтение даже при регрессии блокирующего roundtrip.
            let _ = release_rx.recv_timeout(Duration::from_secs(5));
        });
        let connection = Connection::from_socket(socket).unwrap();
        let fd =
            AsyncFd::new(connection.backend().poll_fd().try_clone_to_owned().unwrap()).unwrap();
        let mut queue = connection.new_event_queue::<RegistryState>();
        let mut state = RegistryState::default();
        let mut operation = Box::pin(roundtrip_async(&connection, &fd, &mut queue, &mut state));
        tokio::select! {
            result = &mut operation => panic!("roundtrip completed without callback: {result:?}"),
            seen = seen_rx => { assert_ne!(seen.unwrap(), 0); }
        }
        let result = tokio::time::timeout(Duration::from_millis(100), operation).await;
        drop(release_tx);
        server.join().unwrap();
        assert!(result.is_err(), "expected deadline, got {result:?}");
    }

    #[tokio::test]
    async fn synthetic_wayland_sync_callback_completes() {
        let (socket, mut peer) = StdUnixStream::pair().unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        peer.set_write_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let server = std::thread::spawn(move || {
            let callback = read_sync_request(&mut peer);
            reply_to_sync(&mut peer, callback);
            peer
        });
        let connection = Connection::from_socket(socket).unwrap();
        let fd =
            AsyncFd::new(connection.backend().poll_fd().try_clone_to_owned().unwrap()).unwrap();
        let mut queue = connection.new_event_queue::<RegistryState>();
        let mut state = RegistryState::default();
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            roundtrip_async(&connection, &fd, &mut queue, &mut state),
        )
        .await;
        let _peer = server.join().unwrap();
        result.expect("synthetic roundtrip deadline").unwrap();
    }

    #[tokio::test]
    async fn synthetic_wayland_peer_disconnect_is_an_error_not_a_timeout() {
        let (socket, mut peer) = StdUnixStream::pair().unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let server = std::thread::spawn(move || {
            read_sync_request(&mut peer);
            drop(peer);
        });
        let connection = Connection::from_socket(socket).unwrap();
        let fd =
            AsyncFd::new(connection.backend().poll_fd().try_clone_to_owned().unwrap()).unwrap();
        let mut queue = connection.new_event_queue::<RegistryState>();
        let mut state = RegistryState::default();
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            roundtrip_async(&connection, &fd, &mut queue, &mut state),
        )
        .await;
        server.join().unwrap();
        assert!(
            matches!(result, Ok(Err(_))),
            "expected backend disconnect, got {result:?}"
        );
    }
}

pub struct WlEventConnection<T> {
    connection: Connection,
    fd: AsyncFd<OwnedFd>,
    globals: GlobalList,
    event_queue: EventQueue<T>,
    queue_handle: QueueHandle<T>,
}

impl<T> WlEventConnection<T>
where
    T: Dispatch<wl_callback::WlCallback, Arc<AtomicBool>> + 'static,
{
    pub async fn connect() -> anyhow::Result<Self> {
        let connection = connect_async().await?;
        let fd = AsyncFd::new(connection.backend().poll_fd().try_clone_to_owned()?)?;
        let mut queue = connection.new_event_queue::<RegistryState>();
        let registry = connection.display().get_registry(&queue.handle(), ());
        let mut state = RegistryState::default();
        roundtrip_async(&connection, &fd, &mut queue, &mut state).await?;
        let globals = GlobalList {
            registry,
            queue,
            state,
            bound: RefCell::new(Vec::new()),
        };
        let event_queue = connection.new_event_queue::<T>();
        let queue_handle = event_queue.handle();

        Ok(Self {
            connection,
            fd,
            globals,
            event_queue,
            queue_handle,
        })
    }

    pub async fn roundtrip(&mut self, state: &mut T) -> anyhow::Result<()> {
        roundtrip_async(&self.connection, &self.fd, &mut self.event_queue, state).await?;
        self.globals.update()
    }

    pub fn get_foreign_toplevel_manager(&self) -> anyhow::Result<ZwlrForeignToplevelManagerV1>
    where
        T: Dispatch<ZwlrForeignToplevelManagerV1, ()>,
    {
        self.globals
            .bind::<ZwlrForeignToplevelManagerV1, T, ()>(
                &self.queue_handle,
                1..=ZwlrForeignToplevelManagerV1::interface().version,
                (),
            )
            .map_err(std::convert::Into::into)
    }

    pub fn get_kwin_idle(&self) -> anyhow::Result<OrgKdeKwinIdle>
    where
        T: Dispatch<OrgKdeKwinIdle, ()>,
    {
        self.globals
            .bind::<OrgKdeKwinIdle, T, ()>(
                &self.queue_handle,
                1..=OrgKdeKwinIdle::interface().version,
                (),
            )
            .map_err(std::convert::Into::into)
    }

    pub fn get_ext_idle(&self) -> anyhow::Result<ExtIdleNotifierV1>
    where
        T: Dispatch<ExtIdleNotifierV1, ()>,
    {
        self.globals
            .bind::<ExtIdleNotifierV1, T, ()>(
                &self.queue_handle,
                1..=ExtIdleNotifierV1::interface().version,
                (),
            )
            .map_err(std::convert::Into::into)
    }

    pub fn get_ext_idle_notification(&self, timeout: u32) -> anyhow::Result<ExtIdleNotificationV1>
    where
        T: Dispatch<ExtIdleNotifierV1, ()>
            + Dispatch<WlSeat, ()>
            + Dispatch<ExtIdleNotificationV1, ()>,
    {
        let seat: WlSeat =
            self.globals
                .bind(&self.queue_handle, 1..=WlSeat::interface().version, ())?;

        let idle = self.get_ext_idle()?;
        Ok(idle.get_idle_notification(timeout, &seat, &self.queue_handle, ()))
    }

    pub fn get_kwin_idle_timeout(&self, timeout: u32) -> anyhow::Result<OrgKdeKwinIdleTimeout>
    where
        T: Dispatch<OrgKdeKwinIdle, ()>
            + Dispatch<OrgKdeKwinIdleTimeout, ()>
            + Dispatch<WlSeat, ()>,
    {
        let seat: WlSeat =
            self.globals
                .bind(&self.queue_handle, 1..=WlSeat::interface().version, ())?;

        let idle = self.get_kwin_idle()?;
        Ok(idle.get_idle_timeout(&seat, timeout, &self.queue_handle, ()))
    }

    pub fn get_ext_foreign_toplevel_list(&self) -> anyhow::Result<ExtForeignToplevelListV1>
    where
        T: Dispatch<ExtForeignToplevelListV1, ()>,
    {
        self.globals
            .bind::<ExtForeignToplevelListV1, T, ()>(
                &self.queue_handle,
                1..=ExtForeignToplevelListV1::interface().version,
                (),
            )
            .map_err(std::convert::Into::into)
    }

    pub fn get_cosmic_toplevel_info_v2(&self) -> anyhow::Result<ZcosmicToplevelInfoV1>
    where
        T: Dispatch<ZcosmicToplevelInfoV1, ()>,
    {
        self.globals
            .bind::<ZcosmicToplevelInfoV1, T, ()>(
                &self.queue_handle,
                2..=ZcosmicToplevelInfoV1::interface().version,
                (),
            )
            .map_err(std::convert::Into::into)
    }
}
