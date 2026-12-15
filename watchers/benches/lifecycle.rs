//! Синтетическая стоимость lifecycle и idle recovery без подключения к desktop или серверу.
//! Tokio использует виртуальное время; измеряем реальное время обработки сценария.

#[cfg(target_os = "linux")]
#[macro_use]
extern crate log;
#[cfg(target_os = "linux")]
use watchers::CollectorExit;
#[cfg(target_os = "linux")]
#[allow(dead_code)]
#[path = "../src/watchers/idle.rs"]
mod idle;
#[cfg(target_os = "linux")]
// Custom harness компилирует cfg(test)-вспомогательные типы, но не запускает unit-тесты.
#[allow(dead_code, unused_imports)]
#[path = "../src/watchers/lifecycle.rs"]
mod lifecycle;

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("SKIPPED: lifecycle benchmark requires Linux");
}

#[cfg(target_os = "linux")]
fn main() {
    linux::run();
}

#[cfg(target_os = "linux")]
mod linux {
    use super::{idle, lifecycle, CollectorExit};
    use async_trait::async_trait;
    use chrono::{TimeDelta, TimeZone, Utc};
    use lifecycle::{Driver, Policy};
    use std::{future::pending, hint::black_box, time::Instant};
    use tokio::{
        sync::watch,
        time::{timeout, Duration},
    };

    const SAMPLES: usize = 7;
    const LIFECYCLE_ITERATIONS: usize = 200;
    const IDLE_ITERATIONS: usize = 20_000;

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum Operation {
        Open(usize, bool),
        Capture(usize),
        Publish,
        Close(usize),
    }

    #[derive(Clone, Copy)]
    enum Action {
        Ready,
        Empty,
        Fail,
        Pending,
        Stop,
    }

    use Action::{Empty, Fail, Pending, Ready, Stop};
    use Operation::{Capture, Close, Open, Publish};

    struct DropProbe<'a>(&'a mut usize);

    impl Drop for DropProbe<'_> {
        fn drop(&mut self) {
            *self.0 += 1;
        }
    }

    struct Scripted {
        candidates: usize,
        steps: &'static [(Operation, Action)],
        next: usize,
        build_count: usize,
        open_count: usize,
        open_seconds: &'static [u64],
        start: tokio::time::Instant,
        pending_started: usize,
        pending_dropped: usize,
        stop: watch::Sender<bool>,
    }

    impl Scripted {
        async fn act(&mut self, operation: Operation) -> anyhow::Result<bool> {
            let (expected, action) = *self.steps.get(self.next).expect("unexpected operation");
            assert_eq!(operation, expected);
            assert_eq!(self.pending_started, self.pending_dropped);
            self.next += 1;
            match action {
                Ready => Ok(true),
                Empty => Ok(false),
                Fail => anyhow::bail!("synthetic failure"),
                Pending | Stop => {
                    self.pending_started += 1;
                    if matches!(action, Stop) {
                        self.stop.send_replace(true);
                    }
                    let _probe = DropProbe(&mut self.pending_dropped);
                    pending().await
                }
            }
        }
    }

    #[async_trait]
    impl Driver for Scripted {
        type Backend = usize;
        type Sample = ();

        fn candidates(&self) -> usize {
            self.candidates
        }
        fn build(&mut self, index: usize) -> usize {
            assert!(
                matches!(self.steps.get(self.next), Some((Open(expected, _), _)) if *expected == index)
            );
            self.build_count += 1;
            index
        }

        async fn open(&mut self, backend: &mut usize, recovering: bool) -> anyhow::Result<()> {
            assert_eq!(
                self.start.elapsed(),
                Duration::from_secs(self.open_seconds[self.open_count])
            );
            self.open_count += 1;
            self.act(Open(*backend, recovering)).await.map(|_| ())
        }

        async fn capture(&mut self, backend: &mut usize) -> anyhow::Result<Option<()>> {
            self.act(Capture(*backend))
                .await
                .map(|sample| sample.then_some(()))
        }

        async fn publish(&mut self, _: ()) -> anyhow::Result<()> {
            self.act(Publish).await.map(|_| ())
        }

        async fn close(&mut self, backend: usize) -> anyhow::Result<()> {
            self.act(Close(backend)).await.map(|_| ())
        }
    }

    struct Case {
        name: &'static str,
        candidates: usize,
        poll_seconds: u64,
        steps: &'static [(Operation, Action)],
        open_seconds: &'static [u64],
        expected: CollectorExit,
        virtual_seconds: u64,
        cancellations: usize,
    }

    const CASES: &[Case] = &[
        Case {
            name: "steady_poll_and_shutdown",
            candidates: 2,
            poll_seconds: 2,
            steps: &[
                (Open(0, false), Ready),
                (Capture(0), Ready),
                (Publish, Ready),
                (Capture(0), Empty),
                (Capture(0), Stop),
                (Close(0), Ready),
            ],
            open_seconds: &[0],
            expected: CollectorExit::Shutdown,
            virtual_seconds: 4,
            cancellations: 1,
        },
        Case {
            name: "startup_exhaustion_and_recovery",
            candidates: 2,
            poll_seconds: 2,
            steps: &[
                (Open(0, false), Fail),
                (Close(0), Ready),
                (Open(1, false), Pending),
                (Close(1), Ready),
                (Open(0, true), Ready),
                (Capture(0), Stop),
                (Close(0), Ready),
            ],
            open_seconds: &[0, 0, 11],
            expected: CollectorExit::Shutdown,
            virtual_seconds: 11,
            cancellations: 2,
        },
        Case {
            name: "capture_errors_failover",
            candidates: 2,
            poll_seconds: 2,
            steps: &[
                (Open(0, false), Ready),
                (Capture(0), Fail),
                (Capture(0), Fail),
                (Capture(0), Fail),
                (Close(0), Ready),
                (Open(1, true), Ready),
                (Capture(1), Stop),
                (Close(1), Ready),
            ],
            open_seconds: &[0, 5],
            expected: CollectorExit::Shutdown,
            virtual_seconds: 5,
            cancellations: 1,
        },
        Case {
            name: "capture_timeout_failover",
            candidates: 2,
            poll_seconds: 2,
            steps: &[
                (Open(0, false), Ready),
                (Capture(0), Pending),
                (Close(0), Ready),
                (Open(1, true), Ready),
                (Capture(1), Ready),
                (Publish, Ready),
                (Capture(1), Stop),
                (Close(1), Ready),
            ],
            open_seconds: &[0, 3],
            expected: CollectorExit::Shutdown,
            virtual_seconds: 5,
            cancellations: 2,
        },
        Case {
            name: "degraded_recovery_backoff",
            candidates: 1,
            poll_seconds: 2,
            steps: &[
                (Open(0, false), Ready),
                (Capture(0), Pending),
                (Close(0), Ready),
                (Open(0, true), Fail),
                (Close(0), Ready),
                (Open(0, true), Fail),
                (Close(0), Ready),
                (Open(0, true), Fail),
                (Close(0), Ready),
                (Open(0, true), Ready),
                (Capture(0), Stop),
                (Close(0), Ready),
            ],
            open_seconds: &[0, 3, 5, 9, 13],
            expected: CollectorExit::Shutdown,
            virtual_seconds: 13,
            cancellations: 2,
        },
        Case {
            name: "recovery_backoff_reset",
            candidates: 1,
            poll_seconds: 2,
            steps: &[
                (Open(0, false), Ready),
                (Capture(0), Pending),
                (Close(0), Ready),
                (Open(0, true), Fail),
                (Close(0), Ready),
                (Open(0, true), Ready),
                (Capture(0), Empty),
                (Capture(0), Pending),
                (Close(0), Ready),
                (Open(0, true), Ready),
                (Capture(0), Stop),
                (Close(0), Ready),
            ],
            open_seconds: &[0, 3, 5, 10],
            expected: CollectorExit::Shutdown,
            virtual_seconds: 10,
            cancellations: 3,
        },
        Case {
            name: "publish_timeout_keeps_backend",
            candidates: 2,
            poll_seconds: 2,
            steps: &[
                (Open(0, false), Ready),
                (Capture(0), Ready),
                (Publish, Pending),
                (Capture(0), Ready),
                (Publish, Ready),
                (Capture(0), Stop),
                (Close(0), Ready),
            ],
            open_seconds: &[0],
            expected: CollectorExit::Shutdown,
            virtual_seconds: 14,
            cancellations: 2,
        },
        Case {
            name: "cancelled_publish",
            candidates: 2,
            poll_seconds: 2,
            steps: &[
                (Open(0, false), Ready),
                (Capture(0), Ready),
                (Publish, Stop),
                (Close(0), Ready),
            ],
            open_seconds: &[0],
            expected: CollectorExit::Shutdown,
            virtual_seconds: 0,
            cancellations: 1,
        },
        Case {
            name: "cleanup_timeout",
            candidates: 2,
            poll_seconds: 2,
            steps: &[
                (Open(0, false), Ready),
                (Capture(0), Pending),
                (Close(0), Pending),
            ],
            open_seconds: &[0],
            expected: CollectorExit::CleanupFailed,
            virtual_seconds: 7,
            cancellations: 2,
        },
        Case {
            name: "invalid_zero_poll",
            candidates: 2,
            poll_seconds: 0,
            steps: &[],
            open_seconds: &[],
            expected: CollectorExit::UnexpectedStop,
            virtual_seconds: 0,
            cancellations: 0,
        },
    ];

    async fn lifecycle_case(case: &Case) {
        let (stop, rx) = watch::channel(false);
        let start = tokio::time::Instant::now();
        let mut driver = Scripted {
            candidates: case.candidates,
            steps: case.steps,
            next: 0,
            build_count: 0,
            open_count: 0,
            open_seconds: case.open_seconds,
            start,
            pending_started: 0,
            pending_dropped: 0,
            stop,
        };
        let mut policy = Policy::new(Duration::from_secs(case.poll_seconds));
        policy.retry_max = Duration::from_secs(4);
        let exit = timeout(
            Duration::from_secs(120),
            lifecycle::run(&mut driver, rx, policy),
        )
        .await
        .expect("virtual benchmark deadline");
        assert_eq!(exit, case.expected);
        assert_eq!(driver.next, case.steps.len());
        assert_eq!(driver.build_count, case.open_seconds.len());
        assert_eq!(driver.open_count, case.open_seconds.len());
        assert_eq!(driver.pending_started, case.cancellations);
        assert_eq!(driver.pending_dropped, case.cancellations);
        assert_eq!(start.elapsed(), Duration::from_secs(case.virtual_seconds));
        black_box(exit);
    }

    fn measure(name: &str, iterations: usize, mut batch: impl FnMut(usize)) {
        // Полный сценарий включает создание синтетического состояния и проверку результата.
        batch(iterations);
        let mut samples = [0.0; SAMPLES];
        for sample in &mut samples {
            let start = Instant::now();
            batch(iterations);
            *sample = start.elapsed().as_secs_f64() * 1e9 / iterations as f64;
        }
        samples.sort_by(f64::total_cmp);
        println!("{name}: wall_ns/scenario median={:.1} min={:.1} max={:.1} batches={SAMPLES} iterations_per_batch={iterations}",
            samples[SAMPLES / 2], samples[0], samples[SAMPLES - 1]);
    }

    fn idle_polled() {
        let now = black_box(Utc.with_ymd_and_hms(2021, 3, 1, 13, 30, 0).unwrap());
        let mut tracker = idle::Tracker::new(now, TimeDelta::seconds(60));
        tracker.recovered(now);
        let status = tracker
            .get_with_last_input(now + TimeDelta::seconds(2), black_box(300))
            .unwrap();
        assert!(
            matches!(&status, idle::Status::Idle { changed: false, last_input_time, duration }
            if *last_input_time == now && *duration == TimeDelta::seconds(2))
        );
        let _ = black_box(status);
        let status = tracker
            .get_with_last_input(now + TimeDelta::seconds(3), black_box(0))
            .unwrap();
        assert!(
            matches!(&status, idle::Status::Active { changed: true, last_input_time }
            if *last_input_time == now + TimeDelta::seconds(3))
        );
        let _ = black_box(status);
    }

    fn idle_reactive() {
        let now = black_box(Utc.with_ymd_and_hms(2021, 3, 1, 13, 30, 0).unwrap());
        let mut tracker = idle::Tracker::new(now, TimeDelta::seconds(60));
        tracker.recovered(now);
        let status = tracker
            .get_observed_reactive(now + TimeDelta::seconds(1))
            .unwrap();
        assert!(status.is_none());
        let _ = black_box(status);
        tracker.mark_idle(now + TimeDelta::seconds(3));
        let status = tracker
            .get_observed_reactive(now + TimeDelta::seconds(3))
            .unwrap();
        assert!(
            matches!(&status, Some(idle::Status::Idle { changed: false, last_input_time, duration })
            if *last_input_time == now && *duration == TimeDelta::seconds(3))
        );
        let _ = black_box(status);
    }

    pub fn run() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        for case in CASES {
            println!(
                "{}: expected_virtual_seconds={}",
                case.name, case.virtual_seconds
            );
            measure(case.name, LIFECYCLE_ITERATIONS, |iterations| {
                runtime.block_on(async {
                    for _ in 0..iterations {
                        lifecycle_case(black_box(case)).await;
                    }
                })
            });
        }
        measure("idle_polled_recovery", IDLE_ITERATIONS, |iterations| {
            for _ in 0..iterations {
                idle_polled();
            }
        });
        measure("idle_reactive_recovery", IDLE_ITERATIONS, |iterations| {
            for _ in 0..iterations {
                idle_reactive();
            }
        });
    }
}
