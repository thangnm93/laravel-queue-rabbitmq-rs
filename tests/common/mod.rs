//! Helpers shared by the integration tests. Every test talks to the real RabbitMQ of `docker-compose.test.yml`.
#![allow(dead_code, missing_docs)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use laravel_queue_rabbitmq::{HostConfig, RabbitMqDriver, RabbitMqQueue, RabbitMqSettings};
use serde_json::{Value, json};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Transport {
    Plain,
    Ssl,
}

fn env(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_owned())
}

pub fn certs(file: &str) -> String {
    format!("{}/{file}", env("RABBITMQ_CERTS", "/certs"))
}

static COUNTER: AtomicU64 = AtomicU64::new(0);

/// A queue or connection name no other test uses.
pub fn unique(prefix: &str) -> String {
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos();
    format!("lqr-{prefix}-{nanos}-{}", COUNTER.fetch_add(1, Ordering::Relaxed))
}

pub fn host(transport: Transport) -> HostConfig {
    HostConfig {
        host: env("RABBITMQ_HOST", "127.0.0.1"),
        port: match transport {
            Transport::Plain => env("RABBITMQ_PORT", "5672").parse().unwrap(),
            Transport::Ssl => env("RABBITMQ_PORT_SSL", "5671").parse().unwrap(),
        },
        user: env("RABBITMQ_USER", "guest"),
        password: env("RABBITMQ_PASSWORD", "guest"),
        vhost: "/".into(),
    }
}

pub fn settings(transport: Transport) -> RabbitMqSettings {
    let mut settings = RabbitMqSettings::default().host(host(transport));
    settings.connection_name = unique("conn");
    settings.heartbeat = Duration::from_secs(30);
    if transport == Transport::Ssl {
        settings.secure = true;
        settings.ssl.cafile = Some(certs("ca.pem"));
    }
    settings
}

pub async fn queue(transport: Transport) -> RabbitMqQueue {
    RabbitMqQueue::connect(settings(transport)).await.unwrap()
}

pub async fn driver(transport: Transport) -> RabbitMqDriver {
    RabbitMqDriver::connect(settings(transport)).await.unwrap()
}

/// A Laravel-for-Rust-shaped JSON payload with an `id`.
pub fn payload(id: &str) -> String {
    json!({"version": 1, "id": id, "job": "tests.job", "data": {"n": 1}, "dispatched_at": 0}).to_string()
}

pub async fn pause(seconds: u64) {
    tokio::time::sleep(Duration::from_secs(seconds)).await;
}

/// Poll until `check` is true, for at most `seconds`.
pub async fn eventually<F, Fut>(seconds: u64, mut check: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = std::time::Instant::now() + Duration::from_secs(seconds);
    loop {
        if check().await {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// The RabbitMQ management API.
pub struct Management {
    client: reqwest::Client,
    base: String,
}

impl Management {
    pub fn new() -> Self {
        Self { client: reqwest::Client::new(), base: env("RABBITMQ_MANAGEMENT_URL", "http://127.0.0.1:15672") }
    }

    fn auth(&self, request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        request.basic_auth(env("RABBITMQ_USER", "guest"), Some(env("RABBITMQ_PASSWORD", "guest")))
    }

    /// The queue's definition (`arguments`, `durable`, `type`, ...), or `None` when it doesn't exist.
    pub async fn queue(&self, name: &str) -> Option<Value> {
        let response = self.auth(self.client.get(format!("{}/api/queues/%2F/{name}", self.base))).send().await.unwrap();
        if response.status() == 404 {
            return None;
        }
        Some(response.json().await.unwrap())
    }

    /// The queue's arguments. RabbitMQ 4 adds `x-queue-type: classic` to queues declared without a type; the
    /// broker adds it, not the declaring client, so it is left out here.
    pub async fn queue_arguments(&self, name: &str) -> Value {
        let mut arguments =
            self.queue(name).await.unwrap_or_else(|| panic!("queue `{name}` should exist"))["arguments"].clone();
        if arguments["x-queue-type"] == "classic" {
            arguments.as_object_mut().unwrap().remove("x-queue-type");
        }
        arguments
    }

    /// Read (and requeue) up to `count` messages of a queue, with their properties.
    pub async fn peek(&self, name: &str, count: u32) -> Vec<Value> {
        let response = self
            .auth(self.client.post(format!("{}/api/queues/%2F/{name}/get", self.base)))
            .json(&json!({"count": count, "ackmode": "ack_requeue_true", "encoding": "auto"}))
            .send()
            .await
            .unwrap();
        response.json().await.unwrap()
    }

    /// Close the server side of the connection with this `connection_name`. The management API lists a connection
    /// only after the broker's next statistics emission (a few seconds), so this waits for it to show up.
    pub async fn close_connection(&self, name: &str) -> usize {
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            let closed = self.close_connection_now(name).await;
            if closed > 0 || std::time::Instant::now() >= deadline {
                return closed;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    /// Close the connection if the management API lists it already.
    pub async fn close_connection_now(&self, name: &str) -> usize {
        let connections: Vec<Value> = self
            .auth(self.client.get(format!("{}/api/connections", self.base)))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let mut closed = 0;
        for connection in connections {
            if connection["client_properties"]["connection_name"] == name {
                let id = connection["name"].as_str().unwrap().replace(' ', "%20");
                self.auth(self.client.delete(format!("{}/api/connections/{id}", self.base))).send().await.unwrap();
                closed += 1;
            }
        }
        closed
    }
}
