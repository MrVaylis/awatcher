use super::config::{Config, FilterResult};
use crate::native_transport::NativeTransport;
use crate::outbox::{Admission, Outbox, Pulse};
use crate::watchers::{idle::Status, WatcherType};
use anyhow::Context;
use aw_client_rust::{AwClient, Event as AwEvent};
use chrono::{DateTime, TimeDelta, Utc};
use reqwest::{header, Client, Method, StatusCode, Url};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::error::Error;
use std::path::PathBuf;
use tokio::{
    sync::{watch, Mutex, Notify},
    time::{sleep, timeout, Duration},
};

struct ReportBucket {
    name: String,
    bucket_type: &'static str,
    registered: Mutex<bool>,
    outbox: Option<Outbox>,
    ready: Notify,
}

struct LegacyTransport {
    client: Client,
    base: Url,
    hostname: String,
}

impl LegacyTransport {
    fn new(client: &AwClient, config: &Config) -> anyhow::Result<Self> {
        let mut headers = header::HeaderMap::new();
        if let Some(key) = &config.api_key {
            let mut value = header::HeaderValue::from_str(&format!("Bearer {key}"))
                .context("Invalid legacy API key")?;
            value.set_sensitive(true);
            headers.insert(header::AUTHORIZATION, value);
        }
        let transport = Client::builder()
            .default_headers(headers)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(5))
            .build()?;
        Ok(Self {
            client: transport,
            base: client.baseurl.clone(),
            hostname: client.hostname.clone(),
        })
    }

    fn url(&self, bucket: &str, heartbeat: bool) -> Url {
        let mut url = self.base.clone();
        let mut path = url.path_segments_mut().expect("HTTP base URL");
        path.pop_if_empty().extend(["api", "0", "buckets", bucket]);
        if heartbeat {
            path.push("heartbeat");
        }
        drop(path);
        url
    }

    async fn register(&self, bucket: &str, kind: &str) -> anyhow::Result<()> {
        let response = self.client.request(Method::POST, self.url(bucket, false)).json(&serde_json::json!({"id":bucket,"client":"awatcher","type":kind,"hostname":self.hostname,"data":{}})).send().await?;
        anyhow::ensure!(
            response.status().is_success() || response.status() == StatusCode::NOT_MODIFIED,
            "Legacy bucket registration returned HTTP {}",
            response.status()
        );
        Ok(())
    }

    async fn heartbeat(
        &self,
        bucket: &str,
        pulse: &Pulse,
    ) -> Result<(), (Option<u16>, anyhow::Error)> {
        let mut url = self.url(bucket, true);
        url.query_pairs_mut()
            .append_pair("pulsetime", &pulse.pulsetime.to_string());
        let response = self
            .client
            .request(Method::POST, url)
            .json(&pulse.event)
            .send()
            .await
            .map_err(|error| (None, anyhow::Error::new(error)))?;
        let status = response.status();
        if status.is_success() {
            Ok(())
        } else {
            Err((
                Some(status.as_u16()),
                anyhow::anyhow!("Legacy endpoint returned HTTP {status}"),
            ))
        }
    }
}

fn idle_event(is_idle: bool, timestamp: DateTime<Utc>, duration: TimeDelta) -> AwEvent {
    let mut data = Map::new();
    data.insert(
        "status".into(),
        Value::String(if is_idle { "afk" } else { "not-afk" }.into()),
    );
    AwEvent {
        id: None,
        timestamp,
        duration,
        data,
    }
}

fn idle_events(status: Status) -> Vec<AwEvent> {
    match status {
        Status::Idle {
            changed: true,
            last_input_time,
            duration,
        } => vec![
            idle_event(false, last_input_time, TimeDelta::zero()),
            idle_event(true, last_input_time, duration + TimeDelta::milliseconds(1)),
        ],
        Status::Idle {
            changed: false,
            last_input_time,
            duration,
        } => vec![idle_event(true, last_input_time, duration)],
        Status::Active {
            changed: true,
            last_input_time,
        } => vec![
            idle_event(
                true,
                last_input_time - TimeDelta::milliseconds(1),
                TimeDelta::zero(),
            ),
            idle_event(false, last_input_time, TimeDelta::zero()),
        ],
        Status::Active {
            changed: false,
            last_input_time,
        } => vec![idle_event(false, last_input_time, TimeDelta::zero())],
    }
}

impl ReportBucket {
    fn new(name: String, bucket_type: &'static str, outbox: Option<Outbox>) -> Self {
        Self {
            name,
            bucket_type,
            registered: Mutex::new(false),
            outbox,
            ready: Notify::new(),
        }
    }

    async fn enqueue(&self, events: Vec<AwEvent>, pulsetime: f64) -> anyhow::Result<()> {
        let Some(queue) = &self.outbox else {
            return Ok(());
        };
        let accepted = queue.enqueue(events, pulsetime).await?;
        self.ready.notify_one();
        anyhow::ensure!(
            accepted == Admission::Accepted,
            "{} outbox quota exceeded; previously accepted observations retained",
            self.bucket_type
        );
        Ok(())
    }
}

pub struct ReportClient {
    pub client: AwClient,
    pub config: Config,
    idle_bucket: ReportBucket,
    active_window_bucket: ReportBucket,
    native: Option<NativeTransport>,
    legacy: Option<LegacyTransport>,
}

impl ReportClient {
    pub async fn new(config: Config) -> anyhow::Result<Self, Box<dyn Error>> {
        let root = if config.no_server {
            None
        } else {
            Some(
                dirs::data_local_dir()
                    .context("Local data directory unavailable")?
                    .join("awatcher")
                    .join("outbox-v1"),
            )
        };
        Self::with_root(config, root, false).await
    }

    /// Явный корень очереди для изолированных профилей и синтетических тестов.
    pub async fn new_with_queue_root(
        config: Config,
        root: PathBuf,
    ) -> anyhow::Result<Self, Box<dyn Error>> {
        Self::with_root(config, Some(root), false).await
    }

    #[cfg(test)]
    async fn new_in_memory(config: Config) -> anyhow::Result<Self, Box<dyn Error>> {
        Self::with_root(config, None, true).await
    }

    async fn with_root(
        config: Config,
        root: Option<PathBuf>,
        memory: bool,
    ) -> anyhow::Result<Self, Box<dyn Error>> {
        let native = if config.no_server {
            None
        } else {
            NativeTransport::from_config(&config)?
        };
        let client = AwClient::new_with_api_key(
            &config.client_host(),
            config.port,
            "awatcher",
            config.api_key.clone(),
        )?;
        let legacy = if !config.no_server && native.is_none() {
            Some(LegacyTransport::new(&client, &config)?)
        } else {
            None
        };

        let hostname = gethostname::gethostname()
            .into_string()
            .map_err(|_| anyhow::anyhow!("Hostname is not UTF-8"))?;
        let idle_bucket_name = format!("aw-watcher-afk_{hostname}");
        let active_window_bucket_name = format!("aw-watcher-window_{hostname}");
        let host = config.client_host().to_ascii_lowercase();
        let host = if host == "localhost" {
            "127.0.0.1"
        } else {
            &host
        };
        let identity = |bucket: &str| {
            serde_json::to_string(&(host, config.port, &config.native_profile_id, bucket))
        };
        let policy_material: Vec<_> = config
            .filters
            .iter()
            .map(|filter| filter.policy_material())
            .collect();
        let policy = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&policy_material)?)
        );
        let open = |bucket: &str, policy: String| {
            let identity = identity(bucket);
            let root = root.clone();
            let no_server = config.no_server;
            async move {
                if no_server {
                    return Ok::<_, anyhow::Error>(None);
                }
                #[cfg(test)]
                if memory {
                    return Outbox::memory().map(Some);
                }
                let _ = memory;
                Outbox::open(root.context("Outbox root is required")?, identity?, policy)
                    .await
                    .map(Some)
            }
        };
        let (idle, window) = tokio::try_join!(
            open(&idle_bucket_name, String::new()),
            open(&active_window_bucket_name, policy)
        )?;
        if !config.no_server && native.is_none() {
            warn!("Legacy /api/0 uses a durable local outbox and HTTP acknowledgements; server commit and idempotency are not guaranteed");
        }
        Ok(Self {
            client,
            config,
            idle_bucket: ReportBucket::new(idle_bucket_name, "afkstatus", idle),
            active_window_bucket: ReportBucket::new(
                active_window_bucket_name,
                "currentwindow",
                window,
            ),
            native,
            legacy,
        })
    }

    fn bucket(&self, kind: WatcherType) -> &ReportBucket {
        match kind {
            WatcherType::Idle => &self.idle_bucket,
            WatcherType::ActiveWindow => &self.active_window_bucket,
        }
    }

    pub(crate) fn mark_discontinuous(&self, kind: WatcherType) {
        if let Some(queue) = &self.bucket(kind).outbox {
            queue.mark_gap();
        }
    }

    async fn flush_pending(&self, kind: WatcherType) -> anyhow::Result<()> {
        let bucket = self.bucket(kind);
        let Some(queue) = &bucket.outbox else {
            return Ok(());
        };
        let mut registered = bucket.registered.lock().await;
        let mut rejected = false;
        // Ограничиваем одну порцию доставки; второй collector работает независимо.
        for _ in 0..32 {
            let Some(pending) = queue.front().await? else {
                break;
            };
            let pulse: Pulse =
                serde_json::from_slice(&pending.body).context("Invalid stored heartbeat")?;
            if !*registered {
                if let Some(native) = &self.native {
                    native
                        .register(&bucket.name, bucket.bucket_type)
                        .await
                        .map_err(|error| error.into_inner())?;
                } else {
                    self.legacy
                        .as_ref()
                        .context("Legacy transport is unavailable")?
                        .register(&bucket.name, bucket.bucket_type)
                        .await?;
                }
                *registered = true;
            }
            let result = if let Some(native) = &self.native {
                native
                    .heartbeat(&bucket.name, &pulse, &pending.body)
                    .await
                    .map_err(|error| (error.status(), error.into_inner()))
            } else {
                self.legacy
                    .as_ref()
                    .context("Legacy transport is unavailable")?
                    .heartbeat(&bucket.name, &pulse)
                    .await
            };
            match result {
                Ok(()) => queue.acknowledge(pending).await?,
                Err((status, error)) => {
                    if status == Some(404) {
                        *registered = false;
                    }
                    if matches!(status, Some(400 | 413 | 422)) {
                        queue.reject(pending).await?;
                        error!(
                            "{} heartbeat rejected and retained in local outbox (HTTP {})",
                            bucket.bucket_type,
                            status.unwrap()
                        );
                        rejected = true;
                    } else {
                        // Повтор всегда использует прежний payload и request_id.
                        return Err(error.context(format!(
                            "{} heartbeat delivery failed; pending observation retained",
                            bucket.bucket_type
                        )));
                    }
                }
            }
        }
        anyhow::ensure!(
            !rejected,
            "Server rejected one or more heartbeat observations; rejected records retained"
        );
        Ok(())
    }

    pub(crate) async fn deliver(&self, kind: WatcherType, mut stop: watch::Receiver<bool>) {
        let bucket = self.bucket(kind);
        let mut delay = Duration::from_secs(1);
        loop {
            let result = tokio::select! {
                biased;
                _ = stop.wait_for(|requested| *requested) => return,
                result = timeout(Duration::from_secs(10), self.flush_pending(kind)) => result,
            };
            match result {
                Ok(Ok(())) => {
                    delay = Duration::from_secs(1);
                    tokio::select! {
                        biased;
                        _ = stop.wait_for(|requested| *requested) => return,
                        () = bucket.ready.notified() => {},
                        () = sleep(delay) => {},
                    }
                }
                result => {
                    match result {
                        Ok(Err(error)) => warn!("{kind} delivery: {error:#}"),
                        Err(_) => warn!("{kind} delivery timed out; pending observations retained"),
                        Ok(Ok(())) => unreachable!(),
                    }
                    tokio::select! {
                        biased;
                        _ = stop.wait_for(|requested| *requested) => return,
                        () = sleep(delay) => {},
                    }
                    delay = (delay * 2).min(Duration::from_secs(30));
                }
            }
        }
    }

    pub async fn ping(
        &self,
        is_idle: bool,
        timestamp: DateTime<Utc>,
        duration: TimeDelta,
    ) -> anyhow::Result<()> {
        self.enqueue_idle(vec![idle_event(is_idle, timestamp, duration)])
            .await?;
        self.flush_pending(WatcherType::Idle).await
    }

    async fn enqueue_idle(&self, events: Vec<AwEvent>) -> anyhow::Result<()> {
        let pulsetime = (self.config.idle_timeout + self.config.poll_time_idle).num_seconds();
        self.idle_bucket.enqueue(events, pulsetime as f64).await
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
        self.enqueue_active_window(app_id, title, extra_data)
            .await?;
        self.flush_pending(WatcherType::ActiveWindow).await
    }

    pub(crate) async fn enqueue_active_window(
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
            self.mark_discontinuous(WatcherType::ActiveWindow);
            return Ok(());
        }

        let event = AwEvent {
            id: None,
            timestamp: Utc::now(),
            duration: TimeDelta::zero(),
            data,
        };

        let interval_margin = self.config.poll_time_window.num_seconds() + 1;
        self.active_window_bucket
            .enqueue(vec![event], interval_margin as f64)
            .await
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

    pub async fn handle_idle_status(&self, status: Status) -> anyhow::Result<()> {
        self.enqueue_idle_status(status).await?;
        self.flush_pending(WatcherType::Idle).await
    }

    pub(crate) async fn enqueue_idle_status(&self, status: Status) -> anyhow::Result<()> {
        self.enqueue_idle(idle_events(status)).await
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
        ReportClient::new_in_memory(Config {
            port,
            host: "127.0.0.1".into(),
            api_key: None,
            native_profile_id: None,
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

    #[tokio::test]
    async fn native_lost_ack_and_restart_reuses_exact_request() {
        use serde_json::json;
        const PROFILE: &str = "0123456789abcdef0123456789abcdef";
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();
        let worker = thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(15);
            let mut heartbeat_bodies = Vec::new();
            for index in 0..7 {
                let mut stream = loop {
                    match listener.accept() {
                        Ok((stream, _)) => break stream,
                        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                            assert!(Instant::now() < deadline, "native mock request timeout");
                            thread::sleep(Duration::from_millis(1));
                        }
                        Err(error) => panic!("native mock accept: {error}"),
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
                let mut length = 0;
                let mut profile = None;
                loop {
                    let mut header = String::new();
                    assert!(reader.read_line(&mut header).unwrap() > 0);
                    if header == "\r\n" {
                        break;
                    }
                    if let Some((name, value)) = header.split_once(':') {
                        if name.eq_ignore_ascii_case("content-length") {
                            length = value.trim().parse::<usize>().unwrap();
                        }
                        if name.eq_ignore_ascii_case("x-aw-profile-id") {
                            profile = Some(value.trim().to_owned());
                        }
                    }
                }
                assert_eq!(profile.as_deref(), Some(PROFILE));
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                drop(reader);
                let path = line.split_whitespace().nth(1).unwrap();
                let suffix = path.strip_prefix("/api/v1/profile-bound/").unwrap();
                let response = match index {
                    0 | 3 => {
                        assert_eq!(suffix, "info");
                        json!({"api_version":"v1","mode":"durable","durable_writes":true,"profile_id":PROFILE})
                    }
                    1 | 4 => {
                        let bucket = suffix.strip_prefix("buckets/").unwrap();
                        json!({"api_version":"v1","mode":"durable","bucket":{"id":bucket,"type":"afkstatus","client":"awatcher","hostname":"!local","data":{}}})
                    }
                    _ => {
                        let bucket = suffix
                            .strip_prefix("buckets/")
                            .unwrap()
                            .strip_suffix("/heartbeat")
                            .unwrap();
                        let pulse: Pulse = serde_json::from_slice(&body).unwrap();
                        heartbeat_bodies.push(body);
                        if index == 2 {
                            continue;
                        } // Запись принята, HTTP-ответ потерян.
                        let request_id = if index == 5 {
                            "wrong"
                        } else {
                            &pulse.request_id
                        };
                        json!({"api_version":"v1","mode":"durable","durable":true,"bucket_id":bucket,"receipt":{"request_id":request_id,"accepted":1,"event_ids":["1"]}})
                    }
                };
                let bytes = serde_json::to_vec(&response).unwrap();
                write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", bytes.len()).unwrap();
                stream.write_all(&bytes).unwrap();
            }
            assert_eq!(heartbeat_bodies.len(), 3);
            assert_eq!(heartbeat_bodies[0], heartbeat_bodies[1]);
            assert_eq!(heartbeat_bodies[1], heartbeat_bodies[2]);
        });
        let fixture = tempfile::tempdir().unwrap();
        let root = fixture.path().join("outbox");
        let config = || Config {
            port,
            host: "127.0.0.1".into(),
            api_key: None,
            native_profile_id: Some(PROFILE.into()),
            idle_timeout: TimeDelta::seconds(30),
            poll_time_idle: TimeDelta::seconds(3),
            poll_time_window: TimeDelta::seconds(7),
            no_server: false,
            filters: Vec::new(),
        };
        let first = ReportClient::new_with_queue_root(config(), root.clone())
            .await
            .unwrap();
        assert!(first.ping(false, start(), TimeDelta::zero()).await.is_err());
        drop(first);
        let resumed = ReportClient::new_with_queue_root(config(), root)
            .await
            .unwrap();
        assert!(resumed.flush_pending(WatcherType::Idle).await.is_err());
        let queue = resumed.idle_bucket.outbox.as_ref().unwrap();
        assert!(queue.front().await.unwrap().is_some());
        resumed.flush_pending(WatcherType::Idle).await.unwrap();
        assert!(queue.front().await.unwrap().is_none());
        worker.join().unwrap();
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
        heartbeat(&requests[8], "afk", 63);
        assert_eq!(requests[6].body, requests[8].body);
        heartbeat(&requests[9], "afk", 63);
        heartbeat(&requests[10], "window", 8);
    }

    #[tokio::test]
    async fn window_recovery_disables_merge_for_first_confirmed_pulse() {
        let (port, worker) = mock(&[200, 200, 200, 503, 200, 200, 200]);
        let client = client(port).await;
        client
            .send_active_window("synthetic", "window")
            .await
            .unwrap();
        client
            .send_active_window("synthetic", "window")
            .await
            .unwrap();
        client.mark_discontinuous(WatcherType::ActiveWindow);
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
        for (request, pulse) in requests[1..].iter().zip([0, 8, 0, 0, 8, 8]) {
            heartbeat(request, "window", pulse);
        }
        assert_eq!(requests[3].body, requests[4].body);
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
        client.mark_discontinuous(WatcherType::Idle);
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
            (63, "afk"),
            (0, "afk"),
            (63, "afk"),
            (63, "afk"),
            (63, "afk"),
            (63, "not-afk"),
            (63, "not-afk"),
        ]) {
            heartbeat(request, "afk", pulse);
            assert_eq!(request.body["data"]["status"], status);
        }
        assert_eq!(requests[3].body, requests[4].body);
        assert_eq!(requests[7].body, requests[8].body);
        assert_ne!(requests[4].body["timestamp"], requests[5].body["timestamp"]);
        assert!(client
            .idle_bucket
            .outbox
            .as_ref()
            .unwrap()
            .front()
            .await
            .unwrap()
            .is_none());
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
            let pending = client
                .idle_bucket
                .outbox
                .as_ref()
                .unwrap()
                .front()
                .await
                .unwrap()
                .unwrap();
            let pulse: Pulse = serde_json::from_slice(&pending.body).unwrap();
            assert_eq!(pulse.event.data["status"], "afk");
        }
        client.handle_idle_status(idle(false, 63)).await.unwrap();
        let requests = worker.join().unwrap();
        heartbeat(&requests[2], "afk", 63);
        heartbeat(&requests[3], "afk", 63);
        heartbeat(&requests[4], "afk", 63);
        heartbeat(&requests[5], "afk", 63);
        assert_eq!(requests[3].body, requests[4].body);
        assert!(client
            .idle_bucket
            .outbox
            .as_ref()
            .unwrap()
            .front()
            .await
            .unwrap()
            .is_none());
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
        assert!(client
            .idle_bucket
            .outbox
            .as_ref()
            .unwrap()
            .front()
            .await
            .unwrap()
            .is_none());
    }

    #[test]
    fn idle_transition_builds_both_pulses_with_exact_boundaries() {
        let now = start();
        let pair = idle_events(Status::Active {
            changed: true,
            last_input_time: now,
        });
        assert_eq!(pair.len(), 2);
        assert_eq!(pair[0].data["status"], "afk");
        assert_eq!(pair[0].timestamp, now - TimeDelta::milliseconds(1));
        assert_eq!(pair[1].data["status"], "not-afk");
        assert_eq!(pair[1].timestamp, now);
    }
}
