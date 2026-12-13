use anyhow::{anyhow, bail, Context};
use log::warn;
use rustix::event::{poll, PollFd, PollFlags};
use socket2::{Domain, SockAddr, Socket, Type};
use std::{
    env,
    io::{self, IoSlice},
    net::{TcpStream, ToSocketAddrs},
    os::{
        fd::AsFd,
        unix::{ffi::OsStringExt, net::UnixStream},
    },
    str,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};
use x11rb::connection::Connection;
use x11rb::protocol::screensaver::ConnectionExt as ScreensaverConnectionExt;
use x11rb::protocol::xproto::{Atom, AtomEnum, ConnectionExt, GetPropertyReply, Window};
use x11rb::{
    reexports::x11rb_protocol::{
        parse_display::{parse_display, ConnectAddress},
        xauth::get_auth,
    },
    rust_connection::{DefaultStream, PollMode, RustConnection, Stream},
    utils::RawFdContainer,
};

pub(super) struct Deadline {
    cancelled: AtomicBool,
    until: Mutex<Instant>,
}

impl Deadline {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            cancelled: AtomicBool::new(false),
            until: Mutex::new(Instant::now()),
        })
    }

    pub(super) fn reset(&self, duration: Duration) {
        *self.until.lock().unwrap_or_else(|e| e.into_inner()) = Instant::now() + duration;
    }

    pub(super) fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }

    fn check(&self) -> io::Result<Duration> {
        if self.cancelled.load(Ordering::Acquire) {
            return Err(io::Error::other("X11 operation cancelled"));
        }
        let remaining = self
            .until
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "X11 deadline elapsed",
            ));
        }
        Ok(remaining)
    }

    fn wait(&self, fd: &impl AsFd, flags: PollFlags) -> io::Result<()> {
        let mut fds = [PollFd::new(fd, flags)];
        loop {
            let remaining = self.check()?;
            let millis = remaining.as_millis().clamp(1, 100) as i32;
            match poll(&mut fds, millis) {
                Ok(0) | Err(rustix::io::Errno::INTR) => continue,
                Ok(_) => {
                    self.check()?;
                    return Ok(());
                }
                Err(error) => return Err(error.into()),
            }
        }
    }
}

struct DeadlineStream {
    inner: DefaultStream,
    deadline: Arc<Deadline>,
}

impl Stream for DeadlineStream {
    fn poll(&self, mode: PollMode) -> io::Result<()> {
        let mut flags = PollFlags::empty();
        if mode.readable() {
            flags |= PollFlags::IN;
        }
        if mode.writable() {
            flags |= PollFlags::OUT;
        }
        self.deadline.wait(&self.inner, flags)
    }

    fn read(&self, buf: &mut [u8], fds: &mut Vec<RawFdContainer>) -> io::Result<usize> {
        self.deadline.check()?;
        self.inner.read(buf, fds)
    }

    fn write(&self, buf: &[u8], fds: &mut Vec<RawFdContainer>) -> io::Result<usize> {
        self.deadline.check()?;
        self.inner.write(buf, fds)
    }

    fn write_vectored(
        &self,
        bufs: &[IoSlice<'_>],
        fds: &mut Vec<RawFdContainer>,
    ) -> io::Result<usize> {
        self.deadline.check()?;
        self.inner.write_vectored(bufs, fds)
    }
}

fn connect_socket(address: &SockAddr, deadline: &Deadline) -> io::Result<Socket> {
    deadline.check()?;
    let socket = Socket::new(address.domain(), Type::STREAM, None)?;
    socket.set_nonblocking(true)?;
    match socket.connect(address) {
        Ok(()) => {}
        Err(error)
            if error.raw_os_error() == Some(rustix::io::Errno::INPROGRESS.raw_os_error()) =>
        {
            deadline.wait(&socket, PollFlags::OUT)?;
            if let Some(error) = socket.take_error()? {
                return Err(error);
            }
        }
        Err(error) => return Err(error),
    }
    Ok(socket)
}

fn connect_display(
    display: &str,
    deadline: Arc<Deadline>,
) -> anyhow::Result<(RustConnection<DeadlineStream>, usize)> {
    let parsed = parse_display(Some(display))?;
    let screen = usize::from(parsed.screen);
    let mut last_error = None;
    for address in parsed.connect_instruction() {
        deadline.check()?;
        // Address resolution and authority-file loading are isolated in the owning worker.
        // Socket connect, handshake and all protocol requests share the cancellable deadline.
        let addresses = match address {
            ConnectAddress::Socket(path) => {
                let mut abstract_path = vec![0];
                abstract_path.extend(path.as_bytes());
                vec![
                    SockAddr::unix(std::ffi::OsString::from_vec(abstract_path))?,
                    SockAddr::unix(path)?,
                ]
            }
            ConnectAddress::Hostname(host, port) => (host, port)
                .to_socket_addrs()?
                .map(SockAddr::from)
                .collect(),
            _ => continue,
        };
        for address in addresses {
            let socket = match connect_socket(&address, &deadline) {
                Ok(socket) => socket,
                Err(error) => {
                    last_error = Some(error);
                    continue;
                }
            };
            let (inner, (family, address_bytes)) = if address.domain() == Domain::UNIX {
                DefaultStream::from_unix_stream(UnixStream::from(socket))?
            } else {
                DefaultStream::from_tcp_stream(TcpStream::from(socket))?
            };
            let (auth_name, auth_data) = get_auth(family, &address_bytes, parsed.display)
                .unwrap_or(None)
                .unwrap_or_default();
            deadline.check()?;
            let stream = DeadlineStream {
                inner,
                deadline: deadline.clone(),
            };
            let connection = RustConnection::connect_to_stream_with_auth_info(
                stream, screen, auth_name, auth_data,
            )?;
            return Ok((connection, screen));
        }
    }
    Err(last_error
        .map(anyhow::Error::from)
        .unwrap_or_else(|| anyhow!("No usable X11 address")))
}

pub struct WindowData {
    pub title: String,
    pub app_id: String,
    pub wm_instance: String,
}

pub struct X11Client {
    connection: RustConnection<DeadlineStream>,
    screen_root: Window,
}

impl X11Client {
    pub fn new(deadline: Arc<Deadline>) -> anyhow::Result<Self> {
        let display = env::var("DISPLAY").unwrap_or_else(|_| {
            warn!("DISPLAY is not set, using the default value :0");
            ":0".into()
        });
        let (connection, screen_num) = connect_display(&display, deadline)?;
        let screen_root = connection.setup().roots[screen_num].root;

        Ok(X11Client {
            connection,
            screen_root,
        })
    }

    pub fn seconds_since_last_input(&self) -> anyhow::Result<u32> {
        let reply = self
            .connection
            .screensaver_query_info(self.screen_root)?
            .reply()?;

        Ok(reply.ms_since_user_input / 1000)
    }

    pub fn active_window_data(&self) -> anyhow::Result<Option<WindowData>> {
        let client = self;
        let focus: Window = client.find_active_window()?;
        if focus == 0 || focus == 1 || focus == client.screen_root {
            return Ok(None);
        }

        let name = client.get_property(
            focus,
            client.intern_atom("_NET_WM_NAME")?,
            "_NET_WM_NAME",
            client.intern_atom("UTF8_STRING")?,
            u32::MAX,
        )?;
        let class = client.get_property(
            focus,
            AtomEnum::WM_CLASS.into(),
            "WM_CLASS",
            AtomEnum::STRING.into(),
            u32::MAX,
        )?;

        let title = str::from_utf8(&name.value).with_context(|| "Invalid title UTF")?;
        let (instance, class) = parse_wm_class(&class)?;

        Ok(Some(WindowData {
            title: title.to_string(),
            app_id: class,
            wm_instance: instance,
        }))
    }

    fn get_property(
        &self,
        window: Window,
        property: Atom,
        property_name: &str,
        property_type: Atom,
        long_length: u32,
    ) -> anyhow::Result<GetPropertyReply> {
        self.connection
            .get_property(false, window, property, property_type, 0, long_length)
            .with_context(|| format!("GetPropertyRequest[{property_name}] failed"))?
            .reply()
            .with_context(|| format!("GetPropertyReply[{property_name}] failed"))
    }

    fn intern_atom(&self, name: &str) -> anyhow::Result<Atom> {
        Ok(self
            .connection
            .intern_atom(false, name.as_bytes())
            .with_context(|| format!("InternAtomRequest[{name}] failed"))?
            .reply()
            .with_context(|| format!("InternAtomReply[{name}] failed"))?
            .atom)
    }

    fn find_active_window(&self) -> anyhow::Result<Window> {
        let window: Atom = AtomEnum::WINDOW.into();
        let net_active_window = self.intern_atom("_NET_ACTIVE_WINDOW")?;
        let active_window = self.get_property(
            self.screen_root,
            net_active_window,
            "_NET_ACTIVE_WINDOW",
            window,
            1,
        )?;

        if active_window.format == 32 && active_window.length == 1 {
            active_window
                .value32()
                .ok_or(anyhow!("Invalid message. Expected value with format = 32"))?
                .next()
                .ok_or(anyhow!("Active window is not found"))
        } else {
            // Query the input focus
            Ok(self
                .connection
                .get_input_focus()
                .with_context(|| "Failed to get input focus")?
                .reply()
                .with_context(|| "Failed to read input focus from reply")?
                .focus)
        }
    }
}

fn parse_wm_class(property: &GetPropertyReply) -> anyhow::Result<(String, String)> {
    if property.format != 8 {
        bail!("Malformed property: wrong format");
    }
    let value = &property.value;
    // The property should contain two null-terminated strings. Find them.
    if let Some(middle) = value.iter().position(|&b| b == 0) {
        let (instance, class) = value.split_at(middle);
        // Remove the null byte at the end of the instance
        let instance = &instance[..instance.len()];
        // Skip the null byte at the beginning of the class
        let mut class = &class[1..];
        // Remove the last null byte from the class, if it is there.
        if class.last() == Some(&0) {
            class = &class[..class.len() - 1];
        }
        Ok((
            std::str::from_utf8(instance)?.to_string(),
            std::str::from_utf8(class)?.to_string(),
        ))
    } else {
        bail!("Missing null byte")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stalled_socket_has_finite_deadline() {
        let (socket, peer) = UnixStream::pair().unwrap();
        let (release, wait) = std::sync::mpsc::channel::<()>();
        let watchdog = std::thread::spawn(move || {
            let _ = wait.recv_timeout(Duration::from_secs(5));
            drop(peer);
        });
        let deadline = Deadline::new();
        deadline.reset(Duration::from_millis(25));
        let started = Instant::now();
        let result = deadline.wait(&socket, PollFlags::IN);
        let elapsed = started.elapsed();
        drop(release);
        watchdog.join().unwrap();
        assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
        assert!(
            elapsed < Duration::from_secs(4),
            "deadline reached only after watchdog"
        );
    }

    #[test]
    fn cancelled_socket_does_not_wait_for_peer() {
        let (socket, _peer) = UnixStream::pair().unwrap();
        let deadline = Deadline::new();
        deadline.reset(Duration::from_secs(10));
        deadline.cancel();
        let error = deadline.wait(&socket, PollFlags::IN).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Other);
        assert_eq!(error.to_string(), "X11 operation cancelled");
        deadline.reset(Duration::from_secs(10));
        assert_eq!(
            deadline.check().unwrap_err().to_string(),
            "X11 operation cancelled"
        );
    }

    #[test]
    fn deadline_distinguishes_ready_socket_from_expired_deadline() {
        use std::io::Write;

        let (socket, mut peer) = UnixStream::pair().unwrap();
        peer.write_all(&[1]).unwrap();
        let deadline = Deadline::new();
        deadline.reset(Duration::from_secs(5));
        deadline.wait(&socket, PollFlags::IN).unwrap();
        deadline.reset(Duration::ZERO);
        assert_eq!(
            deadline.wait(&socket, PollFlags::IN).unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
    }
}
