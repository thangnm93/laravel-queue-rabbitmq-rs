//! Connection and queue settings, read from the same environment variables as the PHP application.

use std::fmt;
use std::time::Duration;

use laravel::config::Env;

/// One broker host, as an entry of the PHP package's `hosts` list.
#[derive(Clone, PartialEq, Eq)]
pub struct HostConfig {
    /// Host name or address.
    pub host: String,
    /// AMQP port (5672 plain, 5671 TLS).
    pub port: u16,
    /// User name.
    pub user: String,
    /// Password.
    pub password: String,
    /// Virtual host.
    pub vhost: String,
}

impl Default for HostConfig {
    fn default() -> Self {
        Self { host: "127.0.0.1".into(), port: 5672, user: "guest".into(), password: "guest".into(), vhost: "/".into() }
    }
}

impl fmt::Debug for HostConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HostConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .field("vhost", &self.vhost)
            .finish()
    }
}

/// TLS options, as the PHP package's `options.ssl_options`.
#[derive(Clone, PartialEq, Eq)]
pub struct SslOptions {
    /// Path of a PEM file with the CA certificates to trust (`cafile`). Without it, the system roots are used.
    pub cafile: Option<String>,
    /// Path of the PEM client certificate (`local_cert`).
    pub local_cert: Option<String>,
    /// Path of the PEM client private key (`local_key`).
    pub local_key: Option<String>,
    /// Whether to verify the broker's certificate (`verify_peer`, true by default).
    pub verify_peer: bool,
    /// Passphrase of the client key (`passphrase`). Encrypted keys are not supported yet; see the docs.
    pub passphrase: Option<String>,
}

impl Default for SslOptions {
    fn default() -> Self {
        Self { cafile: None, local_cert: None, local_key: None, verify_peer: true, passphrase: None }
    }
}

impl fmt::Debug for SslOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SslOptions")
            .field("cafile", &self.cafile)
            .field("local_cert", &self.local_cert)
            .field("local_key", &self.local_key)
            .field("verify_peer", &self.verify_peer)
            .field("passphrase", &self.passphrase.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

/// Everything the driver needs to know about one RabbitMQ connection.
///
/// The defaults of the queue options are those of the PHP package's `QueueConfig`
/// (`QueueConfig.php:9-33`). The setters ignore empty values, as `QueueConfigFactory` does for falsy
/// config values (`QueueConfigFactory.php:30-69`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RabbitMqSettings {
    /// The hosts to try, in random order (`ConnectionFactory.php:216-221`); the first that connects wins.
    pub hosts: Vec<HostConfig>,
    /// The queue jobs join when they don't name one (`queue`, `default`).
    pub queue: String,
    /// Connect on first use (`lazy`, true by default, `ConfigFactory.php:21-25`).
    pub lazy: bool,
    /// Use TLS (`secure`, `ConfigFactory.php:28-32`).
    pub secure: bool,
    /// TLS options.
    pub ssl: SslOptions,
    /// Heartbeat interval; zero disables it (`options.heartbeat`).
    pub heartbeat: Duration,
    /// Time allowed for establishing the TCP connection (`options.connection_timeout`, php-amqplib default 3 s).
    pub connection_timeout: Duration,
    /// Time allowed for one broker round trip (`options.read_write_timeout`).
    pub read_write_timeout: Duration,
    /// The name shown for this connection in the RabbitMQ management UI (`connection_name` client property).
    pub connection_name: String,
    /// Reconnect after the connection dropped. PHP has no such option: a closed connection stays closed.
    pub auto_reconnect: bool,
    /// Publish delayed messages with a priority, and declare queues with `x-max-priority`.
    pub prioritize_delayed: bool,
    /// The `x-max-priority` of queues declared with `prioritize_delayed`.
    pub queue_max_priority: u8,
    /// The exchange to publish to; empty publishes to the default exchange.
    pub exchange: String,
    /// The type of the exchange.
    pub exchange_type: String,
    /// The routing key format; `%s` is the queue name.
    pub exchange_routing_key: String,
    /// Dead-letter rejected messages to the failed exchange.
    pub reroute_failed: bool,
    /// The exchange failed messages go to.
    pub failed_exchange: String,
    /// The routing key format of failed messages; `%s` is the routing key of the queue.
    pub failed_routing_key: String,
    /// Declare quorum queues.
    pub quorum: bool,
}

impl Default for RabbitMqSettings {
    fn default() -> Self {
        Self {
            hosts: vec![HostConfig::default()],
            queue: "default".into(),
            lazy: true,
            secure: false,
            ssl: SslOptions::default(),
            // php-amqplib's defaults (`AMQPConnectionConfig`): the PHP package's own config sets no connection options.
            heartbeat: Duration::ZERO,
            connection_timeout: Duration::from_secs(3),
            read_write_timeout: Duration::from_secs(3),
            connection_name: "laravel-rust".into(),
            auto_reconnect: true,
            prioritize_delayed: false,
            queue_max_priority: 2,
            exchange: String::new(),
            exchange_type: "direct".into(),
            exchange_routing_key: "%s".into(),
            reroute_failed: false,
            failed_exchange: String::new(),
            failed_routing_key: "%s.failed".into(),
            quorum: false,
        }
    }
}

/// PHP's `filter_var($value, FILTER_VALIDATE_BOOLEAN)`: `1`, `true`, `on` and `yes` are true; anything else is
/// false.
#[must_use]
pub fn parse_bool(value: &str) -> bool {
    matches!(value.trim().to_ascii_lowercase().as_str(), "1" | "true" | "on" | "yes")
}

impl RabbitMqSettings {
    /// Read the settings from the environment, with the PHP application's variable names.
    ///
    /// See `docs/configuration.md` for the table.
    #[must_use]
    pub fn from_env(env: &Env) -> Self {
        Self::from_lookup(|key| env.get::<String>(key))
    }

    /// Read the settings through a lookup function, where a missing or empty value is "not set".
    #[must_use]
    pub fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Self {
        let get = |key: &str| lookup(key).filter(|value| !value.is_empty());
        let mut settings = Self::default();

        let default_port = 5672;
        let port = get("RABBITMQ_PORT").and_then(|port| port.parse().ok());
        let user = get("RABBITMQ_USER").unwrap_or_else(|| "guest".into());
        let password = get("RABBITMQ_PASSWORD").unwrap_or_else(|| "guest".into());
        let vhost = get("RABBITMQ_VHOST").unwrap_or_else(|| "/".into());
        // `RABBITMQ_HOST` may list several `host[:port]` entries separated by commas: the PHP `hosts` list.
        settings.hosts = get("RABBITMQ_HOST")
            .unwrap_or_else(|| "127.0.0.1".into())
            .split(',')
            .map(str::trim)
            .filter(|entry| !entry.is_empty())
            .map(|entry| {
                let (host, entry_port) = match entry.rsplit_once(':') {
                    Some((host, port)) if port.parse::<u16>().is_ok() => (host, port.parse().ok()),
                    _ => (entry, None),
                };
                HostConfig {
                    host: host.into(),
                    port: entry_port.or(port).unwrap_or(default_port),
                    user: user.clone(),
                    password: password.clone(),
                    vhost: vhost.clone(),
                }
            })
            .collect();

        if let Some(queue) = get("RABBITMQ_QUEUE") {
            settings.queue = queue;
        }
        settings.lazy = get("RABBITMQ_LAZY").is_none_or(|value| !matches!(value.as_str(), "false" | "0" | "no"));
        settings.secure = get("RABBITMQ_SECURE").is_some_and(|value| matches!(value.as_str(), "true" | "1" | "yes"));
        settings.ssl = SslOptions {
            cafile: get("RABBITMQ_SSL_CAFILE"),
            local_cert: get("RABBITMQ_SSL_LOCALCERT"),
            local_key: get("RABBITMQ_SSL_LOCALKEY"),
            verify_peer: get("RABBITMQ_SSL_VERIFY_PEER").is_none_or(|value| parse_bool(&value)),
            passphrase: get("RABBITMQ_SSL_PASSPHRASE"),
        };
        // php-amqplib only enables the heartbeat for values above zero (`ConfigFactory.php:90-94`).
        if let Some(heartbeat) = get("RABBITMQ_HEARTBEAT").and_then(|value| value.parse::<u64>().ok()) {
            settings.heartbeat = Duration::from_secs(heartbeat);
        }
        if let Some(seconds) = get("RABBITMQ_READ_WRITE_TIMEOUT").and_then(|value| value.parse::<f64>().ok()) {
            settings.read_write_timeout = Duration::from_secs_f64(seconds.max(0.0));
        }
        if let Some(seconds) = get("RABBITMQ_CONNECTION_TIMEOUT").and_then(|value| value.parse::<f64>().ok()) {
            settings.connection_timeout = Duration::from_secs_f64(seconds.max(0.0));
        }
        if let Some(value) = get("RABBITMQ_CONNECTION_NAME") {
            settings.connection_name = value;
        }
        if let Some(value) = get("RABBITMQ_AUTO_RECONNECT") {
            settings.auto_reconnect = parse_bool(&value);
        }

        if let Some(value) = get("RABBITMQ_PRIORITIZE_DELAYED") {
            settings.prioritize_delayed = parse_bool(&value);
        }
        if let Some(value) = get("RABBITMQ_QUEUE_MAX_PRIORITY") {
            settings = settings.queue_max_priority(&value);
        }
        if let Some(value) = get("RABBITMQ_EXCHANGE") {
            settings.exchange = value;
        }
        if let Some(value) = get("RABBITMQ_EXCHANGE_TYPE") {
            settings.exchange_type = value;
        }
        if let Some(value) = get("RABBITMQ_EXCHANGE_ROUTING_KEY") {
            settings.exchange_routing_key = value;
        }
        if let Some(value) = get("RABBITMQ_REROUTE_FAILED") {
            settings.reroute_failed = parse_bool(&value);
        }
        if let Some(value) = get("RABBITMQ_FAILED_EXCHANGE") {
            settings.failed_exchange = value;
        }
        if let Some(value) = get("RABBITMQ_FAILED_ROUTING_KEY") {
            settings.failed_routing_key = value;
        }
        if let Some(value) = get("RABBITMQ_QUORUM") {
            settings.quorum = parse_bool(&value);
        }

        settings
    }

    /// Set the max priority. Like PHP's `setQueueMaxPriority`, only integers above 1 are accepted
    /// (`QueueConfig.php:118-125`); anything else keeps the current value.
    #[must_use]
    pub fn queue_max_priority(mut self, value: &str) -> Self {
        if let Ok(priority) = value.trim().parse::<i64>()
            && priority > 1
        {
            self.queue_max_priority = u8::try_from(priority).unwrap_or(u8::MAX);
        }
        self
    }

    /// Set the queue jobs join by default. An empty name is ignored.
    #[must_use]
    pub fn queue(mut self, queue: &str) -> Self {
        if !queue.is_empty() {
            self.queue = queue.into();
        }
        self
    }

    /// Replace the host list with one host.
    #[must_use]
    pub fn host(mut self, host: HostConfig) -> Self {
        self.hosts = vec![host];
        self
    }

    /// Add a host to try when the others don't connect.
    #[must_use]
    pub fn with_extra_host(mut self, host: HostConfig) -> Self {
        self.hosts.push(host);
        self
    }

    /// Set the exchange. An empty value is ignored (the default exchange stays).
    #[must_use]
    pub fn exchange(mut self, exchange: &str) -> Self {
        if !exchange.is_empty() {
            self.exchange = exchange.into();
        }
        self
    }

    /// Set the exchange type. An empty value is ignored.
    #[must_use]
    pub fn exchange_type(mut self, kind: &str) -> Self {
        if !kind.is_empty() {
            self.exchange_type = kind.into();
        }
        self
    }

    /// Set the routing key format. An empty value is ignored.
    #[must_use]
    pub fn exchange_routing_key(mut self, format: &str) -> Self {
        if !format.is_empty() {
            self.exchange_routing_key = format.into();
        }
        self
    }

    /// Set the exchange failed messages are dead-lettered to. An empty value is ignored.
    #[must_use]
    pub fn failed_exchange(mut self, exchange: &str) -> Self {
        if !exchange.is_empty() {
            self.failed_exchange = exchange.into();
        }
        self
    }

    /// Set the failed routing key format. An empty value is ignored.
    #[must_use]
    pub fn failed_routing_key(mut self, format: &str) -> Self {
        if !format.is_empty() {
            self.failed_routing_key = format.into();
        }
        self
    }
}
