//! Независимый от Tokio крайний срок остановки процесса.

use std::{
    io,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc,
    },
    thread,
    time::{Duration, Instant},
};
use tokio::sync::watch;

pub(crate) const HARD_LIMIT: Duration = Duration::from_secs(15);
const SIGNAL_POLL: Duration = Duration::from_millis(50);
const TIMEOUT_EXIT: i32 = 124;

#[derive(Clone)]
pub(crate) struct ShutdownHandle {
    requested: Arc<AtomicBool>,
}

impl ShutdownHandle {
    pub(crate) fn request(&self) {
        self.requested.store(true, Ordering::Release);
    }
}

pub(crate) struct ShutdownWatchdog {
    handle: ShutdownHandle,
    receiver: watch::Receiver<bool>,
    finished: mpsc::Sender<()>,
    worker: thread::JoinHandle<()>,
    registrations: Vec<signal_hook_registry::SigId>,
}

impl ShutdownWatchdog {
    pub(crate) fn start() -> io::Result<Self> {
        Self::with_limit(HARD_LIMIT)
    }

    fn with_limit(limit: Duration) -> io::Result<Self> {
        let requested = Arc::new(AtomicBool::new(false));
        let mut registrations = Vec::new();
        for signal in [libc::SIGTERM, libc::SIGINT] {
            let flag = Arc::clone(&requested);
            // Обработчик сигнала выполняет только lock-free атомарную запись.
            let result = unsafe {
                signal_hook_registry::register(signal, move || flag.store(true, Ordering::Release))
            };
            match result {
                Ok(registration) => registrations.push(registration),
                Err(error) => {
                    for registration in registrations {
                        signal_hook_registry::unregister(registration);
                    }
                    return Err(error);
                }
            }
        }
        let (notification, receiver) = watch::channel(false);
        let (finished, completion) = mpsc::channel();
        let flag = Arc::clone(&requested);
        let worker = match thread::Builder::new()
            .name("awatcher-shutdown-watchdog".into())
            .spawn(move || {
                // Сигнал не зависит от poll асинхронных задач или дискового I/O.
                while !flag.load(Ordering::Acquire) {
                    match completion.recv_timeout(SIGNAL_POLL) {
                        Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => return,
                        Err(mpsc::RecvTimeoutError::Timeout) => {}
                    }
                }
                let deadline = Instant::now() + limit;
                notification.send_replace(true);
                if completion
                    .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                    .is_err()
                {
                    // Никаких деструкторов, блокировок логгера или ожидания runtime.
                    // Уже подтверждённые локальные записи outbox переживают exit.
                    unsafe { libc::_exit(TIMEOUT_EXIT) };
                }
            }) {
            Ok(worker) => worker,
            Err(error) => {
                for registration in registrations {
                    signal_hook_registry::unregister(registration);
                }
                return Err(error);
            }
        };
        Ok(Self {
            handle: ShutdownHandle { requested },
            receiver,
            finished,
            worker,
            registrations,
        })
    }

    pub(crate) fn handle(&self) -> ShutdownHandle {
        self.handle.clone()
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<bool> {
        self.receiver.clone()
    }

    pub(crate) fn finish(self) {
        let _ = self.finished.send(());
        let _ = self.worker.join();
        for registration in self.registrations {
            signal_hook_registry::unregister(registration);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        process::{Command, Stdio},
    };

    #[test]
    fn signal_deadline_survives_a_blocked_runtime_thread() {
        const CHILD: &str = "AWATCHER_TEST_WATCHDOG_CHILD";
        if let Some(ready) = std::env::var_os(CHILD) {
            let _watchdog = ShutdownWatchdog::with_limit(Duration::from_millis(150)).unwrap();
            fs::write(ready, b"ready").unwrap();
            // Имитация непрерываемого poll. Родитель завершит этот же тестовый
            // процесс, если watchdog не сработает в пределах test deadline.
            loop {
                thread::sleep(Duration::from_secs(30));
            }
        }
        let fixture = tempfile::tempdir().unwrap();
        let ready = fixture.path().join("ready");
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "shutdown::tests::signal_deadline_survives_a_blocked_runtime_thread",
            ])
            .env(CHILD, &ready)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let startup = Instant::now() + Duration::from_secs(5);
        while !ready.exists() && Instant::now() < startup {
            if let Some(status) = child.try_wait().unwrap() {
                panic!("Watchdog test child exited during startup: {status}");
            }
            thread::sleep(Duration::from_millis(10));
        }
        if !ready.exists() {
            let _ = child.kill();
            let _ = child.wait();
            panic!("Watchdog test child did not become ready");
        }
        let started = Instant::now();
        let result = unsafe { libc::kill(i32::try_from(child.id()).unwrap(), libc::SIGTERM) };
        if result != 0 {
            let _ = child.kill();
            let _ = child.wait();
            panic!("Failed to signal watchdog test child");
        }
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                assert_eq!(status.code(), Some(TIMEOUT_EXIT));
                assert!(started.elapsed() < Duration::from_secs(3));
                break;
            }
            if started.elapsed() >= Duration::from_secs(3) {
                let _ = child.kill();
                let _ = child.wait();
                panic!("Watchdog did not enforce deadline");
            }
            thread::sleep(Duration::from_millis(10));
        }
    }
}
