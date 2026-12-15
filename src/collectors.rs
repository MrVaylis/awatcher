use anyhow::{anyhow, Result};
use std::{collections::HashMap, future::Future};
use tokio::{
    sync::watch,
    task::{AbortHandle, Id, JoinError, JoinSet},
    time::{timeout, Duration},
};
use watchers::{CollectorExit, WatcherType};

pub(crate) struct Collectors {
    tasks: JoinSet<CollectorExit>,
    kinds: HashMap<Id, WatcherType>,
    unavailable: usize,
    failed: bool,
}

impl Collectors {
    pub(crate) fn new() -> Self {
        Self {
            tasks: JoinSet::new(),
            kinds: HashMap::new(),
            unavailable: 0,
            failed: false,
        }
    }

    pub(crate) fn spawn<F>(&mut self, kind: WatcherType, task: F) -> AbortHandle
    where
        F: Future<Output = CollectorExit> + Send + 'static,
    {
        let handle = self.tasks.spawn(task);
        self.kinds.insert(handle.id(), kind);
        handle
    }

    fn record(&mut self, done: Result<(Id, CollectorExit), JoinError>, stopping: bool) {
        let id = match &done {
            Ok((id, _)) => *id,
            Err(error) => error.id(),
        };
        let kind = self.kinds.remove(&id).expect("registered collector task");
        match done {
            Ok((_, CollectorExit::NoUsableBackendAtStartup)) => {
                self.unavailable += 1;
                warn!("No supported backend for {kind}");
            }
            Ok((_, CollectorExit::Shutdown)) if stopping => {}
            Ok((_, outcome)) => {
                self.failed = true;
                error!("{kind} collector stopped: {outcome:?}");
            }
            Err(error) => {
                self.failed = true;
                let reason = if error.is_panic() {
                    "panic"
                } else {
                    "cancelled"
                };
                error!("{kind} collector stopped ({reason})");
            }
        }
    }

    pub(crate) async fn wait(&mut self) -> Result<()> {
        while let Some(done) = self.tasks.join_next_with_id().await {
            self.record(done, false);
        }
        if self.unavailable == 2 && !self.failed {
            Err(anyhow!("No supported idle or active window backend"))
        } else {
            Err(anyhow!("All collectors have terminated"))
        }
    }

    pub(crate) async fn stop(
        &mut self,
        signal: &watch::Sender<bool>,
        grace: Duration,
    ) -> Result<()> {
        signal.send_replace(true);
        let graceful = timeout(grace, async {
            while let Some(done) = self.tasks.join_next_with_id().await {
                self.record(done, true);
            }
        })
        .await;

        if graceful.is_err() {
            error!("Collector graceful shutdown deadline exceeded");
            self.tasks.abort_all();
            if timeout(Duration::from_secs(1), async {
                while let Some(done) = self.tasks.join_next_with_id().await {
                    self.record(done, true);
                }
            })
            .await
            .is_err()
            {
                error!("Collector abort drain deadline exceeded");
                return Err(anyhow!("Collector abort did not finish within deadline"));
            }
            return Err(anyhow!("Collector shutdown required abort"));
        }
        if self.failed {
            return Err(anyhow!("Collector lifecycle reported a failure"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::pending,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
    };
    use tokio::{sync::oneshot, time::sleep};

    #[derive(Clone, Copy)]
    enum Failure {
        Missing,
        Unexpected,
        Cleanup,
        Shutdown,
        Panic,
        Cancel,
    }

    async fn sibling_survives(failure: Failure, first: WatcherType) {
        let second = match first {
            WatcherType::Idle => WatcherType::ActiveWindow,
            WatcherType::ActiveWindow => WatcherType::Idle,
        };
        let mut group = Collectors::new();
        let (stop, mut rx) = watch::channel(false);
        let bad = group.spawn(first, async move {
            match failure {
                Failure::Missing => CollectorExit::NoUsableBackendAtStartup,
                Failure::Unexpected => CollectorExit::UnexpectedStop,
                Failure::Cleanup => CollectorExit::CleanupFailed,
                Failure::Shutdown => CollectorExit::Shutdown,
                Failure::Panic => panic!("synthetic panic"),
                Failure::Cancel => pending::<CollectorExit>().await,
            }
        });
        if matches!(failure, Failure::Cancel) {
            bad.abort();
        }
        let ticks = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&ticks);
        group.spawn(second, async move {
            loop {
                tokio::select! {
                    _ = rx.wait_for(|requested| *requested) => return CollectorExit::Shutdown,
                    () = sleep(Duration::from_secs(1)) => {
                        counter.fetch_add(1, Ordering::SeqCst);
                    }
                }
            }
        });
        tokio::select! {
            result = group.wait() => panic!("healthy sibling stopped: {result:?}"),
            () = sleep(Duration::from_millis(3500)) => {}
        }
        assert_eq!(group.tasks.len(), 1);
        assert_eq!(group.kinds.len(), 1);
        assert_eq!(group.kinds.values().next(), Some(&second));
        assert_eq!(
            group.unavailable,
            if matches!(failure, Failure::Missing) {
                1
            } else {
                0
            }
        );
        assert_eq!(group.failed, !matches!(failure, Failure::Missing));
        assert!(ticks.load(Ordering::SeqCst) >= 3);
        let result = group.stop(&stop, Duration::from_secs(5)).await;
        assert_eq!(result.is_ok(), matches!(failure, Failure::Missing));
        if !matches!(failure, Failure::Missing) {
            assert_eq!(
                result.unwrap_err().to_string(),
                "Collector lifecycle reported a failure"
            );
        }
        assert!(group.tasks.is_empty());
        assert!(group.kinds.is_empty());
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn idle_missing_window_keeps_running() {
        sibling_survives(Failure::Missing, WatcherType::Idle).await;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn window_missing_idle_keeps_running() {
        sibling_survives(Failure::Missing, WatcherType::ActiveWindow).await;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn both_missing_is_error() {
        let mut group = Collectors::new();
        for kind in [WatcherType::Idle, WatcherType::ActiveWindow] {
            group.spawn(kind, async { CollectorExit::NoUsableBackendAtStartup });
        }
        assert!(group
            .wait()
            .await
            .unwrap_err()
            .to_string()
            .contains("No supported"));
        assert!(group.tasks.is_empty());
        assert!(group.kinds.is_empty());
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn panic_does_not_abort_sibling() {
        sibling_survives(Failure::Panic, WatcherType::Idle).await;
        sibling_survives(Failure::Panic, WatcherType::ActiveWindow).await;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn cancellation_does_not_abort_sibling() {
        sibling_survives(Failure::Cancel, WatcherType::Idle).await;
        sibling_survives(Failure::Cancel, WatcherType::ActiveWindow).await;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn unexpected_return_does_not_abort_sibling() {
        sibling_survives(Failure::Unexpected, WatcherType::Idle).await;
        sibling_survives(Failure::Unexpected, WatcherType::ActiveWindow).await;
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn cleanup_failure_and_unsolicited_shutdown_are_not_normal_exit() {
        for failure in [Failure::Cleanup, Failure::Shutdown] {
            for kind in [WatcherType::Idle, WatcherType::ActiveWindow] {
                sibling_survives(failure, kind).await;
            }
        }
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn mixed_startup_unavailable_and_failure_is_not_both_unavailable() {
        let mut group = Collectors::new();
        group.spawn(WatcherType::Idle, async {
            CollectorExit::NoUsableBackendAtStartup
        });
        group.spawn(WatcherType::ActiveWindow, async {
            CollectorExit::CleanupFailed
        });
        assert_eq!(
            group.wait().await.unwrap_err().to_string(),
            "All collectors have terminated"
        );
        assert_eq!(group.unavailable, 1);
        assert!(group.failed);
        assert!(group.tasks.is_empty());
        assert!(group.kinds.is_empty());
    }

    struct DropProbe(Arc<AtomicUsize>);
    impl Drop for DropProbe {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn shutdown_drains_started_tasks() {
        for cooperative in [true, false] {
            let mut group = Collectors::new();
            let (stop, _) = watch::channel(false);
            let dropped = Arc::new(AtomicUsize::new(0));
            let mut started = Vec::new();
            for kind in [WatcherType::Idle, WatcherType::ActiveWindow] {
                let (tx, rx) = oneshot::channel();
                started.push(rx);
                let mut signal = stop.subscribe();
                let probe = DropProbe(Arc::clone(&dropped));
                group.spawn(kind, async move {
                    let _probe = probe;
                    tx.send(()).unwrap();
                    if cooperative {
                        let _ = signal.wait_for(|requested| *requested).await;
                        CollectorExit::Shutdown
                    } else {
                        pending::<CollectorExit>().await
                    }
                });
            }
            for barrier in started {
                barrier.await.unwrap();
            }
            assert_eq!(dropped.load(Ordering::SeqCst), 0);
            let started = tokio::time::Instant::now();
            let result = group.stop(&stop, Duration::from_secs(5)).await;
            assert_eq!(result.is_ok(), cooperative);
            if cooperative {
                assert_eq!(started.elapsed(), Duration::ZERO);
            } else {
                assert_eq!(
                    result.unwrap_err().to_string(),
                    "Collector shutdown required abort"
                );
                assert!(started.elapsed() >= Duration::from_secs(5));
                assert!(started.elapsed() <= Duration::from_millis(5005));
            }
            assert!(*stop.borrow());
            assert_eq!(dropped.load(Ordering::SeqCst), 2);
            assert!(group.tasks.is_empty());
            assert!(group.kinds.is_empty());
        }
    }
}
