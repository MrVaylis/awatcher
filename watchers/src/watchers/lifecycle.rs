use super::CollectorExit;
use async_trait::async_trait;
use std::future::Future;
use tokio::{
    sync::watch,
    time::{sleep, timeout, Duration},
};

#[derive(Clone, Copy)]
pub(crate) struct Policy {
    pub poll: Duration,
    pub open_timeout: Duration,
    pub capture_timeout: Duration,
    pub publish_timeout: Duration,
    pub close_timeout: Duration,
    pub retry_min: Duration,
    pub retry_max: Duration,
    pub failure_limit: usize,
}

impl Policy {
    pub(crate) fn new(poll: Duration) -> Self {
        Self {
            poll,
            open_timeout: Duration::from_secs(10),
            capture_timeout: poll,
            publish_timeout: Duration::from_secs(10),
            close_timeout: Duration::from_secs(5),
            retry_min: Duration::from_secs(1),
            retry_max: Duration::from_secs(30),
            failure_limit: 3,
        }
    }

    fn valid(self) -> bool {
        !self.poll.is_zero()
            && !self.open_timeout.is_zero()
            && !self.capture_timeout.is_zero()
            && !self.publish_timeout.is_zero()
            && !self.close_timeout.is_zero()
            && !self.retry_min.is_zero()
            && self.retry_min <= self.retry_max
            && self.failure_limit > 0
    }

    fn grow(self, delay: Duration) -> Duration {
        delay.saturating_mul(2).min(self.retry_max)
    }
}

#[async_trait]
pub(crate) trait Driver: Send {
    type Backend: Send;
    type Sample: Send;
    fn candidates(&self) -> usize;
    fn build(&mut self, index: usize) -> Self::Backend;
    async fn open(&mut self, backend: &mut Self::Backend, recovering: bool) -> anyhow::Result<()>;
    async fn capture(
        &mut self,
        backend: &mut Self::Backend,
    ) -> anyhow::Result<Option<Self::Sample>>;
    async fn publish(&mut self, sample: Self::Sample) -> anyhow::Result<()>;
    async fn close(&mut self, backend: Self::Backend) -> anyhow::Result<()>;
}

async fn stopped(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|requested| *requested).await;
}

async fn interruptible<T>(
    stop: &mut watch::Receiver<bool>,
    operation: impl Future<Output = T>,
) -> Option<T> {
    tokio::select! {
        biased;
        () = stopped(stop) => None,
        result = operation => Some(result),
    }
}

async fn close<D: Driver>(driver: &mut D, backend: D::Backend, policy: Policy) -> bool {
    match timeout(policy.close_timeout, driver.close(backend)).await {
        Ok(Ok(())) => true,
        Ok(Err(error)) => {
            error!("Collector cleanup failed: {error}");
            false
        }
        Err(_) => {
            error!("Collector cleanup timed out");
            false
        }
    }
}

pub(crate) async fn run<D: Driver>(
    driver: &mut D,
    mut stop: watch::Receiver<bool>,
    policy: Policy,
) -> CollectorExit {
    if *stop.borrow() || stop.has_changed().is_err() {
        return CollectorExit::Shutdown;
    }
    if !policy.valid() {
        error!("Invalid collector lifecycle policy");
        return CollectorExit::UnexpectedStop;
    }
    let count = driver.candidates();
    if count == 0 {
        return CollectorExit::NoUsableBackendAtStartup;
    }
    let mut next = 0;
    let mut recovering = false;
    let mut retry = policy.retry_min;

    loop {
        let mut selected = None;
        for offset in 0..count {
            let index = (next + offset) % count;
            let mut backend = driver.build(index);
            let opened = interruptible(
                &mut stop,
                timeout(policy.open_timeout, driver.open(&mut backend, recovering)),
            )
            .await;
            match opened {
                Some(Ok(Ok(()))) => {
                    selected = Some((index, backend));
                    break;
                }
                Some(Ok(Err(error))) => debug!("Candidate {index} unavailable: {error}"),
                Some(Err(_)) => warn!("Candidate {index} open timeout"),
                None => {
                    return if close(driver, backend, policy).await {
                        CollectorExit::Shutdown
                    } else {
                        CollectorExit::CleanupFailed
                    };
                }
            }
            // Закрываем также частично инициализированный экземпляр.
            if !close(driver, backend, policy).await {
                return CollectorExit::CleanupFailed;
            }
        }

        let Some((index, mut backend)) = selected else {
            warn!("No usable backend; retrying discovery in {retry:?}");
            recovering = true;
            if interruptible(&mut stop, sleep(retry)).await.is_none() {
                return CollectorExit::Shutdown;
            }
            retry = policy.grow(retry);
            continue;
        };
        recovering = true;
        next = (index + 1) % count;
        let mut failures = 0;

        let stopping = loop {
            match interruptible(
                &mut stop,
                timeout(policy.capture_timeout, driver.capture(&mut backend)),
            )
            .await
            {
                None => break true,
                Some(Err(_)) => {
                    warn!("Candidate {index} capture timeout");
                    break false;
                }
                Some(Ok(Err(error))) => {
                    failures += 1;
                    warn!("Candidate {index} capture failed: {error}");
                    if failures >= policy.failure_limit {
                        break false;
                    }
                }
                Some(Ok(Ok(sample))) => {
                    failures = 0;
                    retry = policy.retry_min;
                    if let Some(sample) = sample {
                        match interruptible(
                            &mut stop,
                            timeout(policy.publish_timeout, driver.publish(sample)),
                        )
                        .await
                        {
                            None => break true,
                            Some(Ok(Ok(()))) => {}
                            Some(Ok(Err(error))) => warn!("Publish failed: {error}"),
                            Some(Err(_)) => warn!("Publish timeout"),
                        }
                    }
                }
            }
            if interruptible(&mut stop, sleep(policy.poll)).await.is_none() {
                break true;
            }
        };
        if !close(driver, backend, policy).await {
            return CollectorExit::CleanupFailed;
        }
        if stopping {
            return CollectorExit::Shutdown;
        }
        if interruptible(&mut stop, sleep(retry)).await.is_none() {
            return CollectorExit::Shutdown;
        }
        retry = policy.grow(retry);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        collections::VecDeque,
        future::pending,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
    };
    use tokio::time::Instant;

    fn assert_virtual_time(actual: Duration, expected: Duration) {
        // Таймеры Tokio имеют миллисекундное разрешение. Допуск учитывает
        // накопленное округление и не скрывает ошибочные задержки.
        assert!(
            actual >= expected && actual <= expected + Duration::from_millis(10),
            "expected {expected:?}, got {actual:?}"
        );
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Event {
        Open(usize, bool),
        Capture(usize),
        Publish,
        Close(usize),
    }

    #[derive(Clone, Copy)]
    enum Outcome {
        Ok,
        NoData,
        Fail,
        Pending,
        Stop,
    }

    use Event::*;
    use Outcome::{Fail, NoData, Ok as Success, Pending, Stop};

    struct DropProbe(Arc<AtomicUsize>);
    impl Drop for DropProbe {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct Fake {
        count: usize,
        steps: VecDeque<(Event, Outcome)>,
        trace: Vec<(Event, Duration)>,
        built: Vec<usize>,
        dropped_at_close: Vec<usize>,
        start: Instant,
        stop: watch::Sender<bool>,
        dropped: Arc<AtomicUsize>,
        live_backends: Arc<AtomicUsize>,
    }

    struct FakeBackend {
        index: usize,
        live: Arc<AtomicUsize>,
    }

    impl Drop for FakeBackend {
        fn drop(&mut self) {
            self.live.fetch_sub(1, Ordering::SeqCst);
        }
    }

    impl Fake {
        fn new(count: usize, steps: &[(Event, Outcome)], stop: watch::Sender<bool>) -> Self {
            Self {
                count,
                steps: steps.iter().copied().collect(),
                trace: Vec::new(),
                built: Vec::new(),
                dropped_at_close: Vec::new(),
                start: Instant::now(),
                stop,
                dropped: Arc::new(AtomicUsize::new(0)),
                live_backends: Arc::new(AtomicUsize::new(0)),
            }
        }

        async fn act(&mut self, event: Event) -> anyhow::Result<bool> {
            let (expected, outcome) = self.steps.pop_front().expect("unexpected operation");
            assert_eq!(event, expected);
            self.trace.push((event, self.start.elapsed()));
            match outcome {
                Outcome::Ok => Ok(true),
                NoData => Ok(false),
                Fail => anyhow::bail!("synthetic failure"),
                Pending | Stop => {
                    let _probe = DropProbe(self.dropped.clone());
                    if matches!(outcome, Stop) {
                        self.stop.send_replace(true);
                    }
                    pending().await
                }
            }
        }
    }

    #[async_trait]
    impl Driver for Fake {
        type Backend = FakeBackend;
        type Sample = usize;
        fn candidates(&self) -> usize {
            self.count
        }
        fn build(&mut self, index: usize) -> FakeBackend {
            assert_eq!(
                self.live_backends.fetch_add(1, Ordering::SeqCst),
                0,
                "replacement built before previous backend was dropped"
            );
            self.built.push(index);
            FakeBackend {
                index,
                live: self.live_backends.clone(),
            }
        }
        async fn open(
            &mut self,
            backend: &mut FakeBackend,
            recovering: bool,
        ) -> anyhow::Result<()> {
            self.act(Open(backend.index, recovering)).await.map(|_| ())
        }
        async fn capture(&mut self, backend: &mut FakeBackend) -> anyhow::Result<Option<usize>> {
            let sample = self.act(Capture(backend.index)).await?;
            Ok(sample.then_some(self.trace.len()))
        }
        async fn publish(&mut self, sample: usize) -> anyhow::Result<()> {
            assert!(matches!(self.trace.last(), Some((Capture(_), _))));
            assert_eq!(sample, self.trace.len(), "stale or duplicated sample");
            self.act(Publish).await.map(|_| ())
        }
        async fn close(&mut self, backend: FakeBackend) -> anyhow::Result<()> {
            self.dropped_at_close
                .push(self.dropped.load(Ordering::SeqCst));
            self.act(Close(backend.index)).await.map(|_| ())
        }
    }

    async fn case(count: usize, steps: &[(Event, Outcome)], expected: CollectorExit) -> Fake {
        let (stop, rx) = watch::channel(false);
        let mut fake = Fake::new(count, steps, stop);
        let mut policy = Policy::new(Duration::from_secs(2));
        policy.open_timeout = Duration::from_secs(3);
        policy.publish_timeout = Duration::from_secs(3);
        policy.close_timeout = Duration::from_secs(2);
        policy.retry_max = Duration::from_secs(4);
        let result = timeout(Duration::from_secs(100), run(&mut fake, rx, policy))
            .await
            .expect("test deadline");
        assert_eq!(result, expected);
        assert_eq!(fake.live_backends.load(Ordering::SeqCst), 0);
        assert!(
            fake.steps.is_empty(),
            "expected operations were not executed"
        );
        let expected_builds: Vec<_> = steps
            .iter()
            .filter_map(|(event, _)| match event {
                Open(index, _) => Some(*index),
                _ => None,
            })
            .collect();
        assert_eq!(
            fake.built, expected_builds,
            "unexpected backend construction"
        );
        fake
    }

    #[tokio::test(start_paused = true)]
    async fn exhausted_startup_closes_every_candidate_and_recovers() {
        let fake = case(
            2,
            &[
                (Open(0, false), Fail),
                (Close(0), Success),
                (Open(1, false), Pending),
                (Close(1), Success),
                (Open(0, true), Success),
                (Capture(0), Stop),
                (Close(0), Success),
            ],
            CollectorExit::Shutdown,
        )
        .await;
        assert_eq!(fake.dropped.load(Ordering::SeqCst), 2);
        assert_virtual_time(fake.trace[3].1, Duration::from_secs(3));
        assert_virtual_time(fake.trace[4].1, Duration::from_secs(4));
        assert_eq!(fake.dropped_at_close, [0, 1, 2]);
    }

    #[tokio::test(start_paused = true)]
    async fn cold_start_retries_with_capped_backoff() {
        let fake = case(
            1,
            &[
                (Open(0, false), Fail),
                (Close(0), Success),
                (Open(0, true), Fail),
                (Close(0), Success),
                (Open(0, true), Fail),
                (Close(0), Success),
                (Open(0, true), Fail),
                (Close(0), Success),
                (Open(0, true), Stop),
                (Close(0), Success),
            ],
            CollectorExit::Shutdown,
        )
        .await;
        for (index, seconds) in [0, 1, 3, 7, 11].into_iter().enumerate() {
            assert_virtual_time(fake.trace[index * 2].1, Duration::from_secs(seconds));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn stop_interrupts_cold_start_backoff() {
        let (stop, rx) = watch::channel(false);
        let mut fake = Fake::new(
            1,
            &[(Open(0, false), Fail), (Close(0), Success)],
            stop.clone(),
        );
        let policy = Policy::new(Duration::from_secs(2));
        tokio::spawn(async move {
            sleep(Duration::from_millis(500)).await;
            stop.send_replace(true);
        });
        assert_eq!(run(&mut fake, rx, policy).await, CollectorExit::Shutdown);
        assert_virtual_time(fake.start.elapsed(), Duration::from_millis(500));
        assert!(fake.steps.is_empty());
        assert_eq!(fake.live_backends.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn three_capture_errors_fail_over_after_cleanup() {
        let fake = case(
            2,
            &[
                (Open(0, false), Success),
                (Capture(0), Fail),
                (Capture(0), Fail),
                (Capture(0), Fail),
                (Close(0), Success),
                (Open(1, true), Success),
                (Capture(1), Stop),
                (Close(1), Success),
            ],
            CollectorExit::Shutdown,
        )
        .await;
        assert_virtual_time(fake.trace[5].1 - fake.trace[4].1, Duration::from_secs(1));
        assert_eq!(fake.dropped.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn capture_timeout_releases_future_before_switch() {
        let fake = case(
            2,
            &[
                (Open(0, false), Success),
                (Capture(0), Pending),
                (Close(0), Success),
                (Open(1, true), Success),
                (Capture(1), Stop),
                (Close(1), Success),
            ],
            CollectorExit::Shutdown,
        )
        .await;
        assert_virtual_time(fake.trace[2].1, Duration::from_secs(2));
        assert_eq!(fake.dropped.load(Ordering::SeqCst), 2);
        assert_eq!(fake.dropped_at_close, [1, 2]);
    }

    #[tokio::test(start_paused = true)]
    async fn no_data_resets_capture_failures_and_publish_errors_do_not_switch() {
        let fake = case(
            2,
            &[
                (Open(0, false), Success),
                (Capture(0), Fail),
                (Capture(0), Fail),
                (Capture(0), NoData),
                (Capture(0), Fail),
                (Capture(0), Fail),
                (Capture(0), Success),
                (Publish, Fail),
                (Capture(0), Success),
                (Publish, Pending),
                (Capture(0), Success),
                (Publish, Fail),
                (Capture(0), Success),
                (Publish, Pending),
                (Capture(0), Fail),
                (Capture(0), Fail),
                (Capture(0), Success),
                (Publish, Success),
                (Capture(0), Stop),
                (Close(0), Success),
            ],
            CollectorExit::Shutdown,
        )
        .await;
        for pair in fake.trace.windows(2) {
            if matches!(pair[0].0, Capture(0)) && pair[1].0 == Publish {
                assert_eq!(pair[0].1, pair[1].1);
            }
        }
        assert_eq!(fake.dropped_at_close, [3]);
    }

    #[tokio::test(start_paused = true)]
    async fn publish_timeout_does_not_consume_capture_failure_budget_or_retry_sample() {
        let fake = case(
            2,
            &[
                (Open(0, false), Success),
                (Capture(0), Fail),
                (Capture(0), Fail),
                (Capture(0), Success),
                (Publish, Pending),
                (Capture(0), Fail),
                (Capture(0), Fail),
                (Capture(0), Fail),
                (Close(0), Success),
                (Open(1, true), Success),
                (Capture(1), Stop),
                (Close(1), Success),
            ],
            CollectorExit::Shutdown,
        )
        .await;
        assert_virtual_time(fake.trace[5].1 - fake.trace[4].1, Duration::from_secs(5));
        assert_eq!(fake.dropped_at_close, [1, 2]);
    }

    #[tokio::test(start_paused = true)]
    async fn degraded_recovery_retries_with_capped_backoff() {
        let fake = case(
            1,
            &[
                (Open(0, false), Success),
                (Capture(0), Pending),
                (Close(0), Success),
                (Open(0, true), Fail),
                (Close(0), Success),
                (Open(0, true), Fail),
                (Close(0), Success),
                (Open(0, true), Fail),
                (Close(0), Success),
                (Open(0, true), Success),
                (Capture(0), Stop),
                (Close(0), Success),
            ],
            CollectorExit::Shutdown,
        )
        .await;
        let times: Vec<_> = fake
            .trace
            .iter()
            .filter_map(|(event, time)| matches!(event, Open(_, true)).then_some(*time))
            .collect();
        assert_eq!(times.len(), 4);
        for (actual, expected) in times.into_iter().zip([3, 5, 9, 13]) {
            assert_virtual_time(actual, Duration::from_secs(expected));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn successful_capture_resets_backoff_after_degraded_recovery() {
        let fake = case(
            1,
            &[
                (Open(0, false), Success),
                (Capture(0), Pending),
                (Close(0), Success),
                (Open(0, true), Fail),
                (Close(0), Success),
                (Open(0, true), Success),
                (Capture(0), NoData),
                (Capture(0), Pending),
                (Close(0), Success),
                (Open(0, true), Success),
                (Capture(0), Stop),
                (Close(0), Success),
            ],
            CollectorExit::Shutdown,
        )
        .await;
        let times: Vec<_> = fake
            .trace
            .iter()
            .filter_map(|(event, time)| matches!(event, Open(_, true)).then_some(*time))
            .collect();
        assert_eq!(times.len(), 3);
        for (actual, expected) in times.into_iter().zip([3, 5, 10]) {
            assert_virtual_time(actual, Duration::from_secs(expected));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn startup_fallback_and_recovery_rotate_through_all_candidates() {
        let fake = case(
            3,
            &[
                (Open(0, false), Fail),
                (Close(0), Success),
                (Open(1, false), Success),
                (Capture(1), Pending),
                (Close(1), Success),
                (Open(2, true), Fail),
                (Close(2), Success),
                (Open(0, true), Success),
                (Capture(0), Stop),
                (Close(0), Success),
            ],
            CollectorExit::Shutdown,
        )
        .await;
        assert_eq!(fake.built, [0, 1, 2, 0]);
        assert_eq!(fake.dropped_at_close, [0, 1, 1, 2]);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_partial_open_is_closed() {
        let fake = case(
            2,
            &[(Open(0, false), Stop), (Close(0), Success)],
            CollectorExit::Shutdown,
        )
        .await;
        assert_eq!(fake.dropped.load(Ordering::SeqCst), 1);
        assert_eq!(fake.dropped_at_close, [1]);
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_publish_is_closed() {
        let fake = case(
            2,
            &[
                (Open(0, false), Success),
                (Capture(0), Success),
                (Publish, Stop),
                (Close(0), Success),
            ],
            CollectorExit::Shutdown,
        )
        .await;
        assert_eq!(fake.dropped.load(Ordering::SeqCst), 1);
        assert_eq!(fake.dropped_at_close, [1]);
    }

    #[tokio::test(start_paused = true)]
    async fn close_failure_and_close_timeout_never_start_replacement() {
        for outcome in [Fail, Pending] {
            let fake = case(
                2,
                &[
                    (Open(0, false), Success),
                    (Capture(0), Pending),
                    (Close(0), outcome),
                ],
                CollectorExit::CleanupFailed,
            )
            .await;
            assert_eq!(fake.dropped_at_close, [1]);
            let expected = if matches!(outcome, Pending) { 4 } else { 2 };
            assert_virtual_time(fake.start.elapsed(), Duration::from_secs(expected));
            assert_eq!(
                fake.dropped.load(Ordering::SeqCst),
                if matches!(outcome, Pending) { 2 } else { 1 }
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cleanup_failure_is_terminal_during_partial_open_and_shutdown() {
        for opening in [Fail, Pending, Stop] {
            for closing in [Fail, Pending] {
                let fake = case(
                    2,
                    &[(Open(0, false), opening), (Close(0), closing)],
                    CollectorExit::CleanupFailed,
                )
                .await;
                assert_eq!(
                    fake.dropped_at_close,
                    [if matches!(opening, Pending | Stop) {
                        1
                    } else {
                        0
                    }]
                );
            }
        }
        for closing in [Fail, Pending] {
            let fake = case(
                2,
                &[
                    (Open(0, false), Success),
                    (Capture(0), Stop),
                    (Close(0), closing),
                ],
                CollectorExit::CleanupFailed,
            )
            .await;
            assert_eq!(fake.dropped_at_close, [1]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn invalid_policy_and_missing_candidates_do_not_open() {
        case(0, &[], CollectorExit::NoUsableBackendAtStartup).await;
        let valid = Policy::new(Duration::from_secs(2));
        for policy in [
            Policy {
                poll: Duration::ZERO,
                ..valid
            },
            Policy {
                open_timeout: Duration::ZERO,
                ..valid
            },
            Policy {
                capture_timeout: Duration::ZERO,
                ..valid
            },
            Policy {
                publish_timeout: Duration::ZERO,
                ..valid
            },
            Policy {
                close_timeout: Duration::ZERO,
                ..valid
            },
            Policy {
                retry_min: Duration::ZERO,
                ..valid
            },
            Policy {
                retry_max: Duration::ZERO,
                ..valid
            },
            Policy {
                retry_min: Duration::from_secs(3),
                retry_max: Duration::from_secs(2),
                ..valid
            },
            Policy {
                failure_limit: 0,
                ..valid
            },
        ] {
            let (stop, rx) = watch::channel(false);
            let mut fake = Fake::new(1, &[], stop);
            assert_eq!(
                run(&mut fake, rx, policy).await,
                CollectorExit::UnexpectedStop
            );
            assert!(fake.trace.is_empty());
            assert!(fake.built.is_empty());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn already_stopped_or_closed_signal_does_not_construct_backend() {
        let (stop, rx) = watch::channel(true);
        let mut fake = Fake::new(1, &[], stop);
        let policy = Policy::new(Duration::from_secs(2));
        assert_eq!(run(&mut fake, rx, policy).await, CollectorExit::Shutdown);
        assert!(fake.built.is_empty());
        let (sender, rx) = watch::channel(false);
        drop(sender);
        assert_eq!(run(&mut fake, rx, policy).await, CollectorExit::Shutdown);
        assert!(fake.built.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn stop_interrupts_poll_sleep_and_recovery_backoff() {
        for recovering in [false, true] {
            let (stop, rx) = watch::channel(false);
            let steps = if recovering {
                [
                    (Open(0, false), Success),
                    (Capture(0), Pending),
                    (Close(0), Success),
                ]
            } else {
                [
                    (Open(0, false), Success),
                    (Capture(0), NoData),
                    (Close(0), Success),
                ]
            };
            let mut fake = Fake::new(2, &steps, stop.clone());
            let stop_at = Duration::from_millis(if recovering { 2500 } else { 500 });
            let (exit, ()) = tokio::join!(
                run(&mut fake, rx, Policy::new(Duration::from_secs(2))),
                async {
                    sleep(stop_at).await;
                    stop.send_replace(true);
                },
            );
            assert_eq!(exit, CollectorExit::Shutdown);
            assert!(fake.steps.is_empty());
            assert_virtual_time(fake.start.elapsed(), stop_at);
            assert_eq!(fake.live_backends.load(Ordering::SeqCst), 0);
        }
    }
}
