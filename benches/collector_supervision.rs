//! Синтетические сценарии supervisor и загрузки конфигурации с явным временным файлом.
//! Время Tokio виртуальное; результат измеряется через монотонные часы ОС.

#[cfg(target_os = "linux")]
#[macro_use]
extern crate log;
#[cfg(target_os = "linux")]
// Custom harness компилирует cfg(test)-вспомогательные типы, но не запускает unit-тесты.
#[allow(dead_code, unused_imports)]
#[path = "../src/collectors.rs"]
mod collectors;
#[cfg(target_os = "linux")]
#[allow(dead_code)]
#[path = "../src/config.rs"]
mod config;

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("SKIPPED: collector_supervision benchmark requires Linux");
}

#[cfg(target_os = "linux")]
fn main() {
    linux::run();
}

#[cfg(target_os = "linux")]
mod linux {
    use super::{collectors::Collectors, config};
    use clap::{value_parser, Arg, ArgMatches, Command};
    use std::{
        future::pending,
        hint::black_box,
        path::{Path, PathBuf},
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
        time::Instant,
    };
    use tokio::{
        sync::{oneshot, watch},
        time::{sleep, timeout, Duration},
    };
    use watchers::{config::defaults, CollectorExit, WatcherType};

    const SAMPLES: usize = 7;
    const ITERATIONS: usize = 200;

    struct DropProbe(Arc<AtomicUsize>);

    impl Drop for DropProbe {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    async fn shutdown_case(cooperative: bool) {
        let mut group = Collectors::new();
        let (stop, _) = watch::channel(false);
        let dropped = Arc::new(AtomicUsize::new(0));
        let mut barriers = Vec::new();
        for kind in [WatcherType::Idle, WatcherType::ActiveWindow] {
            let (started, barrier) = oneshot::channel();
            barriers.push(barrier);
            let mut signal = stop.subscribe();
            let probe = DropProbe(Arc::clone(&dropped));
            group.spawn(kind, async move {
                let _probe = probe;
                started.send(()).unwrap();
                if cooperative {
                    let _ = signal.wait_for(|requested| *requested).await;
                    CollectorExit::Shutdown
                } else {
                    pending::<CollectorExit>().await
                }
            });
        }
        for barrier in barriers {
            barrier.await.unwrap();
        }
        let start = tokio::time::Instant::now();
        let result = group.stop(&stop, Duration::from_secs(5)).await;
        assert_eq!(dropped.load(Ordering::SeqCst), 2);
        if cooperative {
            result.unwrap();
            assert_eq!(start.elapsed(), Duration::ZERO);
        } else {
            assert!(result.unwrap_err().to_string().contains("required abort"));
            assert_eq!(start.elapsed(), Duration::from_secs(5));
        }
        // Повторный stop не должен присоединять ранее завершённые задачи.
        let repeated = group.stop(&stop, Duration::from_secs(5)).await;
        assert_eq!(repeated.is_ok(), cooperative);
    }

    async fn sibling_case(failure: CollectorExit) {
        let mut group = Collectors::new();
        let (stop, mut signal) = watch::channel(false);
        let ticks = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&ticks);
        let dropped = Arc::new(AtomicUsize::new(0));
        let probe = DropProbe(Arc::clone(&dropped));
        group.spawn(WatcherType::Idle, async move { failure });
        group.spawn(WatcherType::ActiveWindow, async move {
            let _probe = probe;
            loop {
                tokio::select! {
                    _ = signal.wait_for(|requested| *requested) => return CollectorExit::Shutdown,
                    () = sleep(Duration::from_secs(1)) => {
                        counter.fetch_add(1, Ordering::SeqCst);
                    }
                }
            }
        });
        tokio::select! {
            biased;
            result = group.wait() => panic!("healthy sibling stopped: {result:?}"),
            () = sleep(Duration::from_millis(3500)) => {}
        }
        assert_eq!(ticks.load(Ordering::SeqCst), 3);
        assert_eq!(dropped.load(Ordering::SeqCst), 0);
        let result = group.stop(&stop, Duration::from_secs(5)).await;
        if failure == CollectorExit::NoUsableBackendAtStartup {
            result.unwrap();
        } else {
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("lifecycle reported a failure"));
        }
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
    }

    async fn both_missing() {
        let mut group = Collectors::new();
        for kind in [WatcherType::Idle, WatcherType::ActiveWindow] {
            group.spawn(kind, async { CollectorExit::NoUsableBackendAtStartup });
        }
        assert!(group
            .wait()
            .await
            .unwrap_err()
            .to_string()
            .contains("No supported idle or active window backend"));
    }

    #[derive(Clone, Copy)]
    enum Supervision {
        CooperativeShutdown,
        ForcedAbort,
        MissingSibling,
        FailedSibling,
        BothMissing,
    }

    async fn supervision_case(case: Supervision) {
        timeout(Duration::from_secs(60), async {
            match case {
                Supervision::CooperativeShutdown => shutdown_case(true).await,
                Supervision::ForcedAbort => shutdown_case(false).await,
                Supervision::MissingSibling => {
                    sibling_case(CollectorExit::NoUsableBackendAtStartup).await
                }
                Supervision::FailedSibling => sibling_case(CollectorExit::UnexpectedStop).await,
                Supervision::BothMissing => both_missing().await,
            }
        })
        .await
        .expect("virtual benchmark deadline");
    }

    fn measure(name: &str, mut batch: impl FnMut()) {
        // Полный сценарий включает создание синтетического состояния и проверку результата.
        batch();
        let mut samples = [0.0; SAMPLES];
        for sample in &mut samples {
            let start = Instant::now();
            batch();
            *sample = start.elapsed().as_secs_f64() * 1e9 / ITERATIONS as f64;
        }
        samples.sort_by(f64::total_cmp);
        println!("{name}: wall_ns/scenario median={:.1} min={:.1} max={:.1} batches={SAMPLES} iterations_per_batch={ITERATIONS}",
            samples[SAMPLES / 2], samples[0], samples[SAMPLES - 1]);
    }

    fn matches(path: &Path, idle: Option<u32>, window: Option<u32>) -> ArgMatches {
        // Все параметры, запрашиваемые production merge_cli, зарегистрированы.
        let command = Command::new("bench")
            .arg(
                Arg::new("config")
                    .long("config")
                    .value_parser(value_parser!(PathBuf)),
            )
            .arg(
                Arg::new("poll-time-idle")
                    .long("poll-time-idle")
                    .value_parser(value_parser!(u32))
                    .default_value(defaults::poll_time_idle_seconds().to_string()),
            )
            .arg(
                Arg::new("poll-time-window")
                    .long("poll-time-window")
                    .value_parser(value_parser!(u32))
                    .default_value(defaults::poll_time_window_seconds().to_string()),
            )
            .arg(
                Arg::new("idle-timeout")
                    .long("idle-timeout")
                    .value_parser(value_parser!(u32)),
            )
            .arg(
                Arg::new("port")
                    .long("port")
                    .value_parser(value_parser!(u16)),
            )
            .arg(
                Arg::new("host")
                    .long("host")
                    .value_parser(value_parser!(String)),
            );
        let mut args = vec![
            "bench".into(),
            "--config".into(),
            path.as_os_str().to_owned(),
        ];
        for (flag, value) in [("--poll-time-idle", idle), ("--poll-time-window", window)] {
            if let Some(value) = value {
                args.push(flag.into());
                args.push(value.to_string().into());
            }
        }
        command.try_get_matches_from(args).unwrap()
    }

    fn config_case(matches: &ArgMatches, expected: Result<(u32, u32), &str>) {
        // new_with_cli читает исключительно явный synthetic config; from_cli/resolve_api_key не вызываются.
        let result = config::new_with_cli(black_box(matches));
        match (result, expected) {
            (Ok(config), Ok((idle, window))) => {
                assert_eq!(config.client.poll_time_idle_seconds, idle);
                assert_eq!(config.client.poll_time_window_seconds, window);
                let _ = black_box(config);
            }
            (Err(error), Err(message)) => {
                assert_eq!(error.to_string(), message);
                let _ = black_box(error);
            }
            _ => panic!("unexpected config validation outcome"),
        }
    }

    pub fn run() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        for (name, case) in [
            ("cooperative_shutdown", Supervision::CooperativeShutdown),
            ("forced_abort", Supervision::ForcedAbort),
            ("missing_sibling", Supervision::MissingSibling),
            ("failed_sibling", Supervision::FailedSibling),
            ("both_missing", Supervision::BothMissing),
        ] {
            measure(name, || {
                runtime.block_on(async {
                    for _ in 0..ITERATIONS {
                        supervision_case(black_box(case)).await;
                    }
                })
            });
        }

        let temp = tempfile::tempdir().unwrap();
        let valid = temp.path().join("valid.toml");
        let zero_idle = temp.path().join("zero-idle.toml");
        let zero_window = temp.path().join("zero-window.toml");
        for (path, idle, window) in [(&valid, 7, 11), (&zero_idle, 0, 11), (&zero_window, 7, 0)] {
            std::fs::write(path, format!("[awatcher]\npoll-time-idle-seconds={idle}\npoll-time-window-seconds={window}\n")).unwrap();
        }
        // ArgMatches и временные файлы готовятся вне измерений. Измеряется тёплая загрузка, TOML и merge/validate.
        for (name, args, expected) in [
            ("config_valid", matches(&valid, None, None), Ok((7, 11))),
            (
                "config_file_zero_idle",
                matches(&zero_idle, None, None),
                Err("poll-time-idle must be positive"),
            ),
            (
                "config_file_zero_window",
                matches(&zero_window, None, None),
                Err("poll-time-window must be positive"),
            ),
            (
                "config_cli_zero_idle",
                matches(&valid, Some(0), None),
                Err("poll-time-idle must be positive"),
            ),
            (
                "config_cli_zero_window",
                matches(&valid, None, Some(0)),
                Err("poll-time-window must be positive"),
            ),
            (
                "config_cli_override_zero_idle",
                matches(&zero_idle, Some(2), None),
                Ok((2, 11)),
            ),
            (
                "config_cli_override_zero_window",
                matches(&zero_window, None, Some(3)),
                Ok((7, 3)),
            ),
        ] {
            measure(name, || {
                for _ in 0..ITERATIONS {
                    config_case(&args, expected);
                }
            });
        }
    }
}
