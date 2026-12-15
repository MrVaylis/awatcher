use super::config::{Config, FilterResult};
use crate::watchers::{idle::Status, WatcherType};
use anyhow::Context;
use aw_client_rust::{AwClient, Event as AwEvent};
use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Map, Value};
use std::collections::{HashMap, VecDeque};
use std::error::Error;
use std::future::Future;
use tokio::sync::Mutex;

struct ReportBucket {
    name: String,
    bucket_type: &'static str,
    state: Mutex<BucketState>,
}

#[derive(Default)]
struct BucketState {
    registered: bool,
    continuous: bool,
}

enum PublishError {
    Retryable(anyhow::Error),
    Rejected(anyhow::Error),
}

impl PublishError {
    fn into_inner(self) -> anyhow::Error {
        match self {
            Self::Retryable(error) | Self::Rejected(error) => error,
        }
    }
}

const MAX_PENDING_IDLE_PULSES: usize = 128;

#[derive(Clone, Copy)]
struct IdlePulse {
    is_idle: bool,
    timestamp: DateTime<Utc>,
    duration: TimeDelta,
    break_before: bool,
}

impl IdlePulse {
    fn new(is_idle: bool, timestamp: DateTime<Utc>, duration: TimeDelta) -> Self {
        Self {
            is_idle,
            timestamp,
            duration,
            break_before: false,
        }
    }
}

#[derive(Default)]
struct PendingIdle {
    pulses: VecDeque<IdlePulse>,
    break_before_next_sample: bool,
}

impl PendingIdle {
    // Переход помещается в очередь целиком, до первого сетевого await.
    fn enqueue(&mut self, status: Status) -> bool {
        let (first, second) = match status {
            Status::Idle {
                changed: true,
                last_input_time,
                duration,
            } => (
                IdlePulse::new(false, last_input_time, TimeDelta::zero()),
                Some(IdlePulse::new(
                    true,
                    last_input_time,
                    duration + TimeDelta::milliseconds(1),
                )),
            ),
            Status::Idle {
                changed: false,
                last_input_time,
                duration,
            } => (IdlePulse::new(true, last_input_time, duration), None),
            Status::Active {
                changed: true,
                last_input_time,
            } => (
                IdlePulse::new(
                    true,
                    last_input_time - TimeDelta::milliseconds(1),
                    TimeDelta::zero(),
                ),
                Some(IdlePulse::new(false, last_input_time, TimeDelta::zero())),
            ),
            Status::Active {
                changed: false,
                last_input_time,
            } => (
                IdlePulse::new(false, last_input_time, TimeDelta::zero()),
                None,
            ),
        };
        self.enqueue_pulses(first, second)
    }

    fn enqueue_pulses(&mut self, mut first: IdlePulse, second: Option<IdlePulse>) -> bool {
        let required = if second.is_some() { 2 } else { 1 };
        if self.pulses.len() + required > MAX_PENDING_IDLE_PULSES {
            self.break_before_next_sample = true;
            return false;
        }
        first.break_before = std::mem::take(&mut self.break_before_next_sample);
        self.pulses.push_back(first);
        self.pulses.extend(second);
        true
    }
}

impl ReportBucket {
    fn new(name: String, bucket_type: &'static str) -> Self {
        Self {
            name,
            bucket_type,
            state: Mutex::new(BucketState::default()),
        }
    }
}

pub struct ReportClient {
    pub client: AwClient,
    pub config: Config,
    idle_bucket: ReportBucket,
    active_window_bucket: ReportBucket,
    pending_idle: Mutex<PendingIdle>,
}

impl ReportClient {
    pub async fn new(config: Config) -> anyhow::Result<Self, Box<dyn Error>> {
        let client = AwClient::new_with_api_key(
            &config.client_host(),
            config.port,
            "awatcher",
            config.api_key.clone(),
        )?;

        let hostname = gethostname::gethostname().into_string().unwrap();
        let idle_bucket_name = format!("aw-watcher-afk_{hostname}");
        let active_window_bucket_name = format!("aw-watcher-window_{hostname}");
        Ok(Self {
            client,
            config,
            idle_bucket: ReportBucket::new(idle_bucket_name, "afkstatus"),
            active_window_bucket: ReportBucket::new(active_window_bucket_name, "currentwindow"),
            pending_idle: Mutex::new(PendingIdle::default()),
        })
    }

    pub(crate) async fn mark_discontinuous(&self, kind: WatcherType) {
        match kind {
            WatcherType::Idle => self.pending_idle.lock().await.break_before_next_sample = true,
            WatcherType::ActiveWindow => {
                self.active_window_bucket.state.lock().await.continuous = false
            }
        }
    }

    async fn send_heartbeat(
        &self,
        bucket: &ReportBucket,
        event: &AwEvent,
        pulsetime: f64,
        break_before: bool,
    ) -> Result<(), PublishError> {
        if self.config.no_server {
            return Ok(());
        }
        // Регистрация и публикация независимы для каждого collector.
        let mut state = bucket.state.lock().await;
        if !state.registered {
            Self::create_bucket(&self.client, &bucket.name, bucket.bucket_type)
                .await
                .map_err(PublishError::Retryable)?;
            state.registered = true;
        }

        // До подтверждения отправки не разрешаем слияние следующего heartbeat
        // через интервал, результат публикации которого неизвестен.
        let pulse = if std::mem::take(&mut state.continuous) && !break_before {
            pulsetime
        } else {
            0.0
        };
        match Self::run_with_retries(|| self.client.heartbeat(&bucket.name, event, pulse)).await {
            Ok(()) => {
                state.continuous = true;
                Ok(())
            }
            Err(error) => {
                let status = error.status().map(|status| status.as_u16());
                if status == Some(404) {
                    state.registered = false;
                }
                let error = anyhow::Error::new(error).context(format!(
                    "Failed to send heartbeat for {}",
                    bucket.bucket_type
                ));
                // Явное отклонение payload не должно навсегда остановить AFK.
                if matches!(status, Some(400 | 413 | 422)) {
                    Err(PublishError::Rejected(error))
                } else {
                    Err(PublishError::Retryable(error))
                }
            }
        }
    }

    async fn run_with_retries<F, Fut, T, E>(f: F) -> Result<T, E>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<T, E>>,
        E: std::error::Error + Send + Sync + 'static,
    {
        for (attempt, &secs) in [1, 2, 4].iter().enumerate() {
            match f().await {
                Ok(val) => return Ok(val),
                Err(e)
                    if e.to_string()
                        .contains("tcp connect error: Connection refused") =>
                {
                    warn!("Failed to connect on attempt #{attempt}, retrying: {e}");

                    tokio::time::sleep(tokio::time::Duration::from_secs(secs)).await;
                }
                Err(e) => return Err(e),
            }
        }

        f().await
    }

    pub async fn ping(
        &self,
        is_idle: bool,
        timestamp: DateTime<Utc>,
        duration: TimeDelta,
    ) -> anyhow::Result<()> {
        if self.config.no_server {
            return Ok(());
        }
        let mut pending = self.pending_idle.lock().await;
        let accepted = pending.enqueue_pulses(IdlePulse::new(is_idle, timestamp, duration), None);
        self.flush_idle(&mut pending, accepted).await
    }

    async fn send_idle_pulse(&self, pulse: IdlePulse) -> Result<(), PublishError> {
        let mut data = Map::new();
        data.insert(
            "status".to_string(),
            Value::String((if pulse.is_idle { "afk" } else { "not-afk" }).to_string()),
        );

        let event = AwEvent {
            id: None,
            timestamp: pulse.timestamp,
            duration: pulse.duration,
            data,
        };

        let pulsetime = (self.config.idle_timeout + self.config.poll_time_idle).num_seconds();
        self.send_heartbeat(
            &self.idle_bucket,
            &event,
            pulsetime as f64,
            pulse.break_before,
        )
        .await
    }

    pub async fn send_active_window(&self, app_id: &str, title: &str) -> anyhow::Result<()> {
        self.send_active_window_with_extra(app_id, title, None)
            .await
    }

    pub async fn send_active_window_with_extra(
        &self,
        app_id: &str,
        title: &str,
        extra_data: Option<HashMap<String, String>>,
    ) -> anyhow::Result<()> {
        let mut data = Map::new();

        if let Some((inserted_app_id, inserted_title)) = self.get_filtered_data(app_id, title) {
            trace!("Reporting app_id: {inserted_app_id}, title: {inserted_title}");

            data.insert("app".to_string(), Value::String(inserted_app_id));
            data.insert("title".to_string(), Value::String(inserted_title));

            if let Some(extra) = extra_data {
                for (key, value) in extra {
                    data.insert(key, Value::String(value));
                }
            }
        } else {
            self.mark_discontinuous(WatcherType::ActiveWindow).await;
            return Ok(());
        }

        let event = AwEvent {
            id: None,
            timestamp: Utc::now(),
            duration: TimeDelta::zero(),
            data,
        };

        let interval_margin = self.config.poll_time_window.num_seconds() + 1;
        self.send_heartbeat(
            &self.active_window_bucket,
            &event,
            interval_margin as f64,
            false,
        )
        .await
        .map_err(PublishError::into_inner)
    }

    fn get_filtered_data(&self, app_id: &str, title: &str) -> Option<(String, String)> {
        let filter_result = self.config.match_window_data(app_id, title);
        match filter_result {
            FilterResult::Replace(replacement) => {
                let app_id = if let Some(replace_app_id) = replacement.replace_app_id {
                    trace!("Replacing app_id by {replace_app_id}");
                    replace_app_id
                } else {
                    app_id.to_string()
                };
                let title = if let Some(replace_title) = replacement.replace_title {
                    trace!("Replacing title by {replace_title}");
                    replace_title
                } else {
                    title.to_string()
                };

                Some((app_id, title))
            }
            FilterResult::Match => {
                trace!("Matched a filter, not reported");
                None
            }
            FilterResult::Skip => Some((app_id.to_string(), title.to_string())),
        }
    }

    async fn create_bucket(
        client: &AwClient,
        bucket_name: &str,
        bucket_type: &str,
    ) -> anyhow::Result<()> {
        let request = || client.create_bucket_simple(bucket_name, bucket_type);

        Self::run_with_retries(request)
            .await
            .with_context(|| format!("Failed to create bucket {bucket_name}"))
    }

    pub async fn handle_idle_status(&self, status: Status) -> anyhow::Result<()> {
        if self.config.no_server {
            return Ok(());
        }
        let mut pending = self.pending_idle.lock().await;
        let accepted = pending.enqueue(status);
        self.flush_idle(&mut pending, accepted).await
    }

    async fn flush_idle(&self, pending: &mut PendingIdle, accepted: bool) -> anyhow::Result<()> {
        if !accepted {
            // Переполнение явно сигнализируется, но не мешает выгрузить старые события.
            error!("Pending idle heartbeat queue is full; observation dropped");
        }
        let mut rejection = None;
        while let Some(pulse) = pending.pulses.front().copied() {
            // Ошибка или отмена оставляет текущую запись и все последующие в очереди.
            match self.send_idle_pulse(pulse).await {
                Ok(()) => {}
                Err(PublishError::Retryable(error)) => return Err(error),
                Err(PublishError::Rejected(error)) => {
                    error!("Idle heartbeat rejected by server; observation dropped: {error:#}");
                    rejection = Some(error);
                }
            }
            pending.pulses.pop_front();
        }
        anyhow::ensure!(accepted, "Pending idle heartbeat queue is full");
        if let Some(error) = rejection {
            return Err(error.context("Server rejected one or more idle heartbeat observations"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::TcpListener,
        thread::{self, JoinHandle},
        time::{Duration, Instant},
    };

    struct Request {
        line: String,
        body: Value,
    }

    type Pause = (
        usize,
        tokio::sync::oneshot::Sender<()>,
        std::sync::mpsc::Receiver<()>,
    );

    // Синтетический HTTP-сервер с ограниченным временем ожидания и отдельным портом.
    fn mock(statuses: &[u16]) -> (u16, JoinHandle<Vec<Request>>) {
        mock_with_pause(statuses, None)
    }

    fn mock_with_pause(
        statuses: &[u16],
        mut pause: Option<Pause>,
    ) -> (u16, JoinHandle<Vec<Request>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();
        let statuses = statuses.to_vec();
        let worker = thread::spawn(move || {
            let mut requests = Vec::new();
            let deadline = Instant::now() + Duration::from_secs(15);
            for (index, status) in statuses.into_iter().enumerate() {
                let mut stream = loop {
                    match listener.accept() {
                        Ok((stream, _)) => break stream,
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            assert!(Instant::now() < deadline, "mock request timeout");
                            thread::sleep(Duration::from_millis(1));
                        }
                        Err(error) => panic!("mock accept: {error}"),
                    }
                };
                stream
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                stream
                    .set_write_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                let mut reader = BufReader::new(&mut stream);
                let mut line = String::new();
                assert!(reader.read_line(&mut line).unwrap() > 0);
                let mut length = None;
                loop {
                    let mut header = String::new();
                    assert!(reader.read_line(&mut header).unwrap() > 0);
                    if header == "\r\n" {
                        break;
                    }
                    if let Some((name, value)) = header.split_once(':') {
                        if name.eq_ignore_ascii_case("content-length") {
                            length = Some(value.trim().parse::<usize>().unwrap());
                        }
                    }
                }
                let mut body = vec![0; length.expect("JSON content length")];
                reader.read_exact(&mut body).unwrap();
                requests.push(Request {
                    line: line.trim_end().into(),
                    body: serde_json::from_slice(&body).unwrap(),
                });
                if pause.as_ref().is_some_and(|(at, _, _)| *at == index) {
                    let (_, arrived, resume) = pause.take().unwrap();
                    arrived.send(()).unwrap();
                    resume.recv_timeout(Duration::from_secs(3)).unwrap();
                    // Сбрасываем соединение без HTTP-ответа: результат запроса неизвестен.
                    continue;
                }
                write!(
                    stream,
                    "HTTP/1.1 {status} mock\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .unwrap();
            }
            requests
        });
        (port, worker)
    }

    async fn client(port: u16) -> ReportClient {
        ReportClient::new(Config {
            port,
            host: "127.0.0.1".into(),
            api_key: None,
            idle_timeout: TimeDelta::seconds(60),
            poll_time_idle: TimeDelta::seconds(3),
            poll_time_window: TimeDelta::seconds(7),
            no_server: false,
            filters: Vec::new(),
        })
        .await
        .unwrap()
    }

    fn start() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2021, 3, 1, 13, 30, 0).unwrap()
    }

    fn creation(request: &Request, kind: &str) {
        assert!(request.line.starts_with("POST /api/0/buckets/aw-watcher-"));
        assert!(!request.line.contains("/heartbeat"));
        assert_eq!(request.body["type"], kind);
    }

    fn heartbeat(request: &Request, bucket: &str, pulse: u32) {
        assert!(
            request
                .line
                .starts_with(&format!("POST /api/0/buckets/aw-watcher-{bucket}_")),
            "{}",
            request.line
        );
        assert!(
            request
                .line
                .ends_with(&format!("/heartbeat?pulsetime={pulse} HTTP/1.1")),
            "{}",
            request.line
        );
    }

    #[tokio::test]
    async fn bucket_failure_isolated_and_missing_bucket_reregistered() {
        let (port, worker) = mock(&[503, 200, 200, 200, 200, 200, 404, 200, 200, 200, 200]);
        let client = client(port).await;
        let now = start();
        assert!(client.ping(false, now, TimeDelta::zero()).await.is_err());
        client
            .send_active_window("synthetic", "window")
            .await
            .unwrap();
        client
            .ping(false, now + TimeDelta::seconds(3), TimeDelta::zero())
            .await
            .unwrap();
        assert!(client
            .ping(false, now + TimeDelta::seconds(6), TimeDelta::zero())
            .await
            .is_err());
        client
            .ping(false, now + TimeDelta::seconds(9), TimeDelta::zero())
            .await
            .unwrap();
        client
            .send_active_window("synthetic", "window")
            .await
            .unwrap();

        let requests = worker.join().unwrap();
        creation(&requests[0], "afkstatus");
        creation(&requests[1], "currentwindow");
        heartbeat(&requests[2], "window", 0);
        creation(&requests[3], "afkstatus");
        heartbeat(&requests[4], "afk", 0);
        heartbeat(&requests[5], "afk", 63);
        heartbeat(&requests[6], "afk", 63);
        creation(&requests[7], "afkstatus");
        heartbeat(&requests[8], "afk", 0);
        assert_eq!(requests[6].body, requests[8].body);
        heartbeat(&requests[9], "afk", 63);
        heartbeat(&requests[10], "window", 8);
    }

    #[tokio::test]
    async fn window_recovery_disables_merge_for_first_confirmed_pulse() {
        let (port, worker) = mock(&[200, 200, 200, 503, 200, 200]);
        let client = client(port).await;
        client
            .send_active_window("synthetic", "window")
            .await
            .unwrap();
        client
            .send_active_window("synthetic", "window")
            .await
            .unwrap();
        client.mark_discontinuous(WatcherType::ActiveWindow).await;
        assert!(client
            .send_active_window("synthetic", "window")
            .await
            .is_err());
        client
            .send_active_window("synthetic", "window")
            .await
            .unwrap();
        client
            .send_active_window("synthetic", "window")
            .await
            .unwrap();
        let requests = worker.join().unwrap();
        creation(&requests[0], "currentwindow");
        for (request, pulse) in requests[1..].iter().zip([0, 8, 0, 0, 8]) {
            heartbeat(request, "window", pulse);
        }
    }

    #[tokio::test]
    async fn partial_idle_transition_retries_only_pending_pulses_in_order() {
        let (port, worker) = mock(&[200, 200, 200, 503, 200, 200, 200, 503, 200, 200, 200]);
        let client = client(port).await;
        let now = start();
        let active = |changed, seconds| Status::Active {
            changed,
            last_input_time: now + TimeDelta::seconds(seconds),
        };
        let idle = |changed, seconds, duration| Status::Idle {
            changed,
            last_input_time: now + TimeDelta::seconds(seconds),
            duration: TimeDelta::seconds(duration),
        };
        client.handle_idle_status(active(false, 0)).await.unwrap();
        assert!(client.handle_idle_status(idle(true, 3, 60)).await.is_err());
        client.mark_discontinuous(WatcherType::Idle).await;
        client
            .handle_idle_status(idle(false, 100, 1))
            .await
            .unwrap();
        client
            .handle_idle_status(idle(false, 100, 4))
            .await
            .unwrap();
        assert!(client.handle_idle_status(active(true, 110)).await.is_err());
        client.handle_idle_status(active(false, 113)).await.unwrap();

        let requests = worker.join().unwrap();
        creation(&requests[0], "afkstatus");
        for (request, (pulse, status)) in requests[1..].iter().zip([
            (0, "not-afk"),
            (63, "not-afk"),
            (63, "afk"),
            (0, "afk"),
            (0, "afk"),
            (63, "afk"),
            (63, "afk"),
            (0, "afk"),
            (63, "not-afk"),
            (63, "not-afk"),
        ]) {
            heartbeat(request, "afk", pulse);
            assert_eq!(request.body["data"]["status"], status);
        }
        assert_eq!(requests[3].body, requests[4].body);
        assert_eq!(requests[7].body, requests[8].body);
        assert_ne!(requests[4].body["timestamp"], requests[5].body["timestamp"]);
        assert!(client.pending_idle.lock().await.pulses.is_empty());
    }

    #[tokio::test]
    async fn cancelled_transition_keeps_unacknowledged_second_pulse() {
        let (arrived, arrival) = tokio::sync::oneshot::channel();
        let (resume, gate) = std::sync::mpsc::channel();
        let (port, worker) = mock_with_pause(&[200; 6], Some((3, arrived, gate)));
        let client = client(port).await;
        let now = start();
        client
            .handle_idle_status(Status::Active {
                changed: false,
                last_input_time: now,
            })
            .await
            .unwrap();
        let idle = |changed, duration| Status::Idle {
            changed,
            last_input_time: now + TimeDelta::seconds(3),
            duration: TimeDelta::seconds(duration),
        };
        {
            let publish = client.handle_idle_status(idle(true, 60));
            tokio::pin!(publish);
            tokio::select! {
                result = &mut publish => panic!("publication finished unexpectedly: {result:?}"),
                arrived = arrival => arrived.unwrap(),
            }
        }
        resume.send(()).unwrap();
        {
            let pending = client.pending_idle.lock().await;
            assert_eq!(pending.pulses.len(), 1);
            assert!(pending.pulses.front().unwrap().is_idle);
        }
        client.handle_idle_status(idle(false, 63)).await.unwrap();
        let requests = worker.join().unwrap();
        heartbeat(&requests[2], "afk", 63);
        heartbeat(&requests[3], "afk", 63);
        heartbeat(&requests[4], "afk", 0);
        heartbeat(&requests[5], "afk", 63);
        assert_eq!(requests[3].body, requests[4].body);
        assert!(client.pending_idle.lock().await.pulses.is_empty());
    }

    #[tokio::test]
    async fn rejected_idle_payload_does_not_block_following_observations() {
        let (port, worker) = mock(&[200, 200, 400, 200, 200]);
        let client = client(port).await;
        let now = start();
        client
            .handle_idle_status(Status::Active {
                changed: false,
                last_input_time: now,
            })
            .await
            .unwrap();
        let idle = |changed, duration| Status::Idle {
            changed,
            last_input_time: now + TimeDelta::seconds(3),
            duration: TimeDelta::seconds(duration),
        };
        let error = client.handle_idle_status(idle(true, 60)).await.unwrap_err();
        assert!(error.to_string().contains("Server rejected"));
        client.handle_idle_status(idle(false, 63)).await.unwrap();
        let requests = worker.join().unwrap();
        heartbeat(&requests[2], "afk", 63);
        heartbeat(&requests[3], "afk", 0);
        heartbeat(&requests[4], "afk", 63);
        assert_eq!(requests[2].body["data"]["status"], "not-afk");
        assert_eq!(requests[3].body["data"]["status"], "afk");
        assert!(client.pending_idle.lock().await.pulses.is_empty());
    }

    #[test]
    fn overflow_preserves_existing_pulses_and_next_transition_is_atomic() {
        let now = start();
        let mut pending = PendingIdle::default();
        for _ in 0..MAX_PENDING_IDLE_PULSES - 1 {
            assert!(pending.enqueue(Status::Active {
                changed: false,
                last_input_time: now
            }));
        }
        assert!(!pending.enqueue(Status::Active {
            changed: true,
            last_input_time: now
        }));
        assert_eq!(pending.pulses.len(), MAX_PENDING_IDLE_PULSES - 1);
        pending.pulses.pop_front();
        assert!(pending.enqueue(Status::Active {
            changed: true,
            last_input_time: now
        }));
        assert_eq!(pending.pulses.len(), MAX_PENDING_IDLE_PULSES);
        let first = &pending.pulses[MAX_PENDING_IDLE_PULSES - 2];
        let second = pending.pulses.back().unwrap();
        assert!(first.is_idle && first.break_before);
        assert!(!second.is_idle && !second.break_before);
    }
}
