use super::{
    idle,
    x11_connection::{Deadline, X11Client},
    Candidate, Sample, WatcherType,
};
use crate::config::Config;
use async_trait::async_trait;
use chrono::Utc;
use std::{
    collections::HashMap,
    sync::{mpsc, Arc},
    thread,
    time::Duration,
};
use tokio::sync::oneshot;

type Capture = anyhow::Result<Option<Sample>>;

struct Worker {
    deadline: Arc<Deadline>,
    request: Option<mpsc::Sender<oneshot::Sender<Capture>>>,
    thread: Option<thread::JoinHandle<()>>,
}

impl Worker {
    fn stop(&mut self) {
        self.deadline.cancel();
        self.request.take();
    }

    async fn join(mut self) -> anyhow::Result<()> {
        self.stop();
        // A running system call cannot be killed by dropping a JoinHandle.
        // Keep ownership until the worker has exited. The lifecycle treats a
        // cleanup timeout as terminal and never starts a replacement worker.
        while self
            .thread
            .as_ref()
            .is_some_and(|thread| !thread.is_finished())
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        if let Some(thread) = self.thread.take() {
            thread
                .join()
                .map_err(|_| anyhow::anyhow!("X11 worker panicked"))?;
        }
        Ok(())
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.stop();
        if self
            .thread
            .as_ref()
            .is_some_and(|thread| !thread.is_finished())
        {
            error!("X11 worker has not exited; cancellation requested, no replacement permitted");
        }
    }
}

struct X11Candidate {
    kind: WatcherType,
    worker: Option<Worker>,
}

pub(super) fn idle_candidate() -> Box<dyn Candidate> {
    Box::new(X11Candidate {
        kind: WatcherType::Idle,
        worker: None,
    })
}

pub(super) fn window_candidate() -> Box<dyn Candidate> {
    Box::new(X11Candidate {
        kind: WatcherType::ActiveWindow,
        worker: None,
    })
}

#[async_trait]
impl Candidate for X11Candidate {
    async fn open(&mut self, config: &Config, recovering: bool) -> anyhow::Result<()> {
        let kind = self.kind;
        let capture_timeout = match kind {
            WatcherType::Idle => config.poll_time_idle.to_std()?,
            WatcherType::ActiveWindow => config.poll_time_window.to_std()?,
        };
        let idle_timeout = config.idle_timeout;
        let deadline = Deadline::new();
        let worker_deadline = deadline.clone();
        let (ready_tx, ready_rx) = oneshot::channel();
        let (request, requests) = mpsc::channel::<oneshot::Sender<Capture>>();
        let thread = thread::Builder::new()
            .name(format!("awatcher-x11-{kind}"))
            .spawn(move || {
                worker_deadline.reset(Duration::from_secs(10));
                let client = X11Client::new(worker_deadline.clone()).and_then(|client| {
                    match kind {
                        WatcherType::Idle => {
                            client.seconds_since_last_input()?;
                        }
                        WatcherType::ActiveWindow => {
                            client.active_window_data()?;
                        }
                    }
                    Ok(client)
                });
                let client = match client {
                    Ok(client) => {
                        if ready_tx.send(Ok(())).is_err() {
                            return;
                        }
                        client
                    }
                    Err(error) => {
                        let _ = ready_tx.send(Err(error));
                        return;
                    }
                };
                let mut tracker = idle::Tracker::new(Utc::now(), idle_timeout);
                if recovering {
                    tracker.recovered(Utc::now());
                }
                while let Ok(response) = requests.recv() {
                    worker_deadline.reset(capture_timeout);
                    let result = match kind {
                        WatcherType::Idle => {
                            client.seconds_since_last_input().and_then(|seconds| {
                                tracker
                                    .get_with_last_input(Utc::now(), seconds)
                                    .map(|status| Some(Sample::Idle(status)))
                            })
                        }
                        WatcherType::ActiveWindow => client.active_window_data().map(|data| {
                            data.map(|data| Sample::Window {
                                app_id: data.app_id,
                                title: data.title,
                                extra: Some(HashMap::from([(
                                    "wm_instance".into(),
                                    data.wm_instance,
                                )])),
                            })
                        }),
                    };
                    if response.send(result).is_err() {
                        break;
                    }
                }
            })?;
        self.worker = Some(Worker {
            deadline,
            request: Some(request),
            thread: Some(thread),
        });
        ready_rx
            .await
            .context("X11 worker stopped during startup")?
    }

    async fn capture(&mut self) -> Capture {
        let (response, receive) = oneshot::channel();
        self.worker
            .as_ref()
            .and_then(|worker| worker.request.as_ref())
            .ok_or_else(|| anyhow::anyhow!("X11 worker is not running"))?
            .send(response)
            .map_err(|_| anyhow::anyhow!("X11 worker stopped"))?;
        receive.await.context("X11 capture response dropped")?
    }

    async fn close(mut self: Box<Self>) -> anyhow::Result<()> {
        if let Some(worker) = self.worker.take() {
            worker.join().await?;
        }
        Ok(())
    }
}

use anyhow::Context;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[tokio::test]
    async fn shutdown_joins_worker_waiting_for_request() {
        let deadline = Deadline::new();
        let stopped = Arc::new(AtomicBool::new(false));
        let marker = stopped.clone();
        let (ready, started) = oneshot::channel();
        let (request, requests) = mpsc::channel::<oneshot::Sender<Capture>>();
        let thread = thread::spawn(move || {
            ready.send(()).unwrap();
            assert!(requests.recv().is_err());
            marker.store(true, Ordering::Release);
        });
        let worker = Worker {
            deadline,
            request: Some(request),
            thread: Some(thread),
        };
        tokio::time::timeout(Duration::from_secs(5), started)
            .await
            .unwrap()
            .unwrap();
        assert!(!stopped.load(Ordering::Acquire));
        tokio::time::timeout(Duration::from_secs(5), worker.join())
            .await
            .unwrap()
            .unwrap();
        assert!(stopped.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn shutdown_reports_worker_panic() {
        let (request, _requests) = mpsc::channel::<oneshot::Sender<Capture>>();
        let worker = Worker {
            deadline: Deadline::new(),
            request: Some(request),
            thread: Some(thread::spawn(|| panic!("synthetic X11 worker panic"))),
        };
        let error = tokio::time::timeout(Duration::from_secs(5), worker.join())
            .await
            .expect("worker join deadline")
            .unwrap_err();
        assert_eq!(error.to_string(), "X11 worker panicked");
    }
}
