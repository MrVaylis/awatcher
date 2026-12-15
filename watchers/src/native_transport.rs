//! Асинхронный транспорт существующего profile-bound API v1.

use anyhow::{anyhow, ensure, Context, Result};
use reqwest::{header, Client, Method, StatusCode, Url};
use serde::Deserialize;
use serde_json::json;
use std::time::Duration;

use crate::{config::Config, outbox::Pulse};

const MAX_ACK_BYTES: usize = 64 * 1024;

#[derive(Debug)]
pub(crate) enum Error {
    Http(StatusCode),
    Invalid(anyhow::Error),
}

impl Error {
    pub fn status(&self) -> Option<u16> {
        match self {
            Self::Http(status) => Some(status.as_u16()),
            Self::Invalid(_) => None,
        }
    }
    pub fn into_inner(self) -> anyhow::Error {
        match self {
            Self::Http(status) => anyhow!("Native endpoint returned HTTP {status}"),
            Self::Invalid(error) => error,
        }
    }
}

pub(crate) struct NativeTransport {
    client: Client,
    base: Url,
    profile: String,
}

fn valid_key(value: &str, max: usize) -> bool {
    !value.is_empty()
        && value.len() <= max
        && !matches!(value, "." | "..")
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

#[derive(Deserialize)]
struct Envelope {
    api_version: String,
    mode: String,
}

impl Envelope {
    fn verify(&self) -> Result<()> {
        ensure!(
            self.api_version == "v1" && self.mode == "durable",
            "Native durable mode was not verified"
        );
        Ok(())
    }
}

#[derive(Deserialize)]
struct InfoAck {
    #[serde(flatten)]
    envelope: Envelope,
    durable_writes: bool,
    profile_id: String,
}

#[derive(Deserialize)]
struct BucketAck {
    #[serde(flatten)]
    envelope: Envelope,
    bucket: aw_client_rust::Bucket,
}

#[derive(Deserialize)]
struct Receipt {
    request_id: String,
    accepted: usize,
    event_ids: Vec<String>,
}

#[derive(Deserialize)]
struct WriteAck {
    #[serde(flatten)]
    envelope: Envelope,
    durable: bool,
    bucket_id: String,
    receipt: Receipt,
}

impl WriteAck {
    fn verify(&self, bucket: &str, request_id: &str) -> Result<()> {
        self.envelope.verify()?;
        ensure!(
            self.durable
                && self.bucket_id == bucket
                && self.receipt.request_id == request_id
                && self.receipt.accepted == 1
                && self.receipt.event_ids.len() <= 1
                && self.receipt.event_ids.iter().all(|id| id
                    .parse::<i64>()
                    .is_ok_and(|value| value > 0 && value.to_string() == *id)),
            "Native durable receipt does not match the pending heartbeat"
        );
        Ok(())
    }
}

impl NativeTransport {
    pub fn from_config(config: &Config) -> Result<Option<Self>> {
        let Some(profile) = &config.native_profile_id else {
            return Ok(None);
        };
        ensure!(
            profile.len() == 32
                && profile
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')),
            "native-profile-id must be 32 lowercase hexadecimal characters"
        );
        ensure!(
            config.port != 0 && matches!(config.client_host().as_str(), "127.0.0.1" | "localhost"),
            "Native durable delivery requires IPv4 loopback"
        );
        ensure!(config.idle_timeout > chrono::TimeDelta::zero() && config.poll_time_idle > chrono::TimeDelta::zero() && config.poll_time_window > chrono::TimeDelta::zero()
            && config.idle_timeout.checked_add(&config.poll_time_idle).is_some_and(|pulse| pulse <= chrono::TimeDelta::seconds(60))
            && config.poll_time_window <= chrono::TimeDelta::seconds(59), "Native API v1 limits pulsetime to 60 seconds; choose compatible idle timeout and polling periods");
        let mut headers = header::HeaderMap::new();
        if let Some(key) = &config.api_key {
            ensure!(
                (16..=256).contains(&key.len()) && key.bytes().all(|byte| byte.is_ascii_graphic()),
                "Invalid native API key"
            );
            let mut value = header::HeaderValue::from_str(&format!("Bearer {key}"))
                .context("Invalid native API key")?;
            value.set_sensitive(true);
            headers.insert(header::AUTHORIZATION, value);
        }
        headers.insert("x-aw-profile-id", header::HeaderValue::from_str(profile)?);
        let client = Client::builder()
            .default_headers(headers)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(1))
            .timeout(Duration::from_secs(5))
            .build()?;
        let base = Url::parse(&format!(
            "http://127.0.0.1:{}/api/v1/profile-bound/",
            config.port
        ))?;
        Ok(Some(Self {
            client,
            base,
            profile: profile.clone(),
        }))
    }

    async fn request<T: serde::de::DeserializeOwned>(
        &self,
        method: Method,
        segments: &[&str],
        body: Option<&[u8]>,
    ) -> std::result::Result<T, Error> {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .map_err(|_| Error::Invalid(anyhow!("Invalid native API URL")))?
            .pop_if_empty()
            .extend(segments);
        let mut request = self.client.request(method, url);
        if let Some(body) = body {
            request = request
                .header(header::CONTENT_TYPE, "application/json")
                .body(body.to_vec());
        }
        let mut response = request.send().await.map_err(|_| {
            Error::Invalid(anyhow!(
                "Native transport failed or response was interrupted"
            ))
        })?;
        if !response.status().is_success() {
            return Err(Error::Http(response.status()));
        }
        if response
            .content_length()
            .is_some_and(|len| len > MAX_ACK_BYTES as u64)
        {
            return Err(Error::Invalid(anyhow!(
                "Native response exceeded acknowledgement limit"
            )));
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| Error::Invalid(anyhow!("Native acknowledgement was interrupted")))?
        {
            if bytes.len().saturating_add(chunk.len()) > MAX_ACK_BYTES {
                return Err(Error::Invalid(anyhow!(
                    "Native response exceeded acknowledgement limit"
                )));
            }
            bytes.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&bytes)
            .map_err(|_| Error::Invalid(anyhow!("Malformed native acknowledgement")))
    }

    pub async fn register(&self, bucket: &str, kind: &str) -> std::result::Result<(), Error> {
        if !valid_key(bucket, 512) {
            return Err(Error::Invalid(anyhow!("Invalid native bucket identity")));
        }
        let info: InfoAck = self.request(Method::GET, &["info"], None).await?;
        info.envelope.verify().map_err(Error::Invalid)?;
        if !info.durable_writes || info.profile_id != self.profile {
            return Err(Error::Invalid(anyhow!(
                "Native profile identity or durable capability mismatch"
            )));
        }
        let body = serde_json::to_vec(
            &json!({"client":"awatcher","type":kind,"hostname":"!local","data":{}}),
        )
        .map_err(|error| Error::Invalid(error.into()))?;
        let ack: BucketAck = self
            .request(Method::POST, &["buckets", bucket], Some(&body))
            .await?;
        ack.envelope.verify().map_err(Error::Invalid)?;
        let actual = ack.bucket;
        if actual.id != bucket
            || actual.client != "awatcher"
            || actual._type != kind
            || actual.hostname != "!local"
            || !actual.data.is_empty()
        {
            return Err(Error::Invalid(anyhow!("Native bucket metadata mismatch")));
        }
        Ok(())
    }

    pub async fn heartbeat(
        &self,
        bucket: &str,
        pulse: &Pulse,
        body: &[u8],
    ) -> std::result::Result<(), Error> {
        let ack: WriteAck = self
            .request(Method::POST, &["buckets", bucket, "heartbeat"], Some(body))
            .await?;
        ack.verify(bucket, &pulse.request_id)
            .map_err(Error::Invalid)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    #[test]
    fn durable_receipt_is_bound_to_operation_and_bucket() {
        let valid = json!({"api_version":"v1","mode":"durable","durable":true,"bucket_id":"test","receipt":{"request_id":"stable","accepted":1,"event_ids":["1"]}});
        let verify = |value: Value| {
            serde_json::from_value::<WriteAck>(value)
                .unwrap()
                .verify("test", "stable")
        };
        assert!(verify(valid.clone()).is_ok());
        for (key, value) in [
            ("durable", json!(false)),
            ("mode", json!("synthetic")),
            ("bucket_id", json!("other")),
        ] {
            let mut wrong = valid.clone();
            wrong[key] = value;
            assert!(verify(wrong).is_err());
        }
        for (key, value) in [
            ("request_id", json!("other")),
            ("accepted", json!(0)),
            ("event_ids", json!(["01"])),
        ] {
            let mut wrong = valid.clone();
            wrong["receipt"][key] = value;
            assert!(verify(wrong).is_err());
        }
        let mut filtered = valid;
        filtered["receipt"]["event_ids"] = json!([]);
        assert!(verify(filtered).is_ok());
    }
}
