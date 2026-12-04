//! The connection-level API: the Rust counterpart of the PHP package's `RabbitMQQueue` class.
//!
//! [`RabbitMqQueue`] owns the connection, a consuming channel and a publishing channel, declares queues and
//! exchanges the way the PHP package does, and publishes and pops messages. [`crate::RabbitMqDriver`] maps it onto
//! the framework's [`Driver`](laravel::queue::Driver) trait.

use std::collections::HashSet;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use amq_protocol_tcp::{HandshakeResult, TcpStream};
use lapin::options::{
    BasicGetOptions, BasicPublishOptions, ConfirmSelectOptions, ExchangeDeclareOptions, ExchangeDeleteOptions,
    QueueBindOptions, QueueDeclareOptions, QueueDeleteOptions, QueuePurgeOptions,
};
use lapin::publisher_confirm::Confirmation;
use lapin::types::FieldTable;
use lapin::uri::{AMQPAuthority, AMQPQueryString, AMQPScheme, AMQPUri, AMQPUserInfo};
use lapin::{Channel, Connection, ConnectionProperties, ExchangeKind};
use tokio::sync::Mutex as AsyncMutex;

use crate::error::{broker, fail, is_not_found, is_stale, is_stale_error};
use crate::job::RabbitMqJob;
use crate::settings::{HostConfig, RabbitMqSettings};
use crate::topology::{Arguments, field_table, header_attempts, message_properties};

/// Options of one publish, as the `$options` array of the PHP `pushRaw` (`RabbitMQQueue.php:758-768`).
#[derive(Clone, Debug, Default)]
pub struct PublishOptions {
    /// The attempts recorded in the message's `laravel.attempts` header.
    pub attempts: u32,
    /// Publish to this exchange instead of the configured one (an empty string is the default exchange).
    pub exchange: Option<String>,
    /// The type of the exchange when it has to be declared.
    pub exchange_type: Option<String>,
}

#[derive(Default)]
struct State {
    connection: Option<Arc<Connection>>,
    consumer: Option<Channel>,
    publisher: Option<Channel>,
    /// Whether the connection was ever established. A lazy queue that never connected may connect; one that lost
    /// its connection reconnects only with `auto_reconnect`.
    connected_once: bool,
}

struct Inner {
    settings: RabbitMqSettings,
    state: AsyncMutex<State>,
    queues: Mutex<HashSet<String>>,
    exchanges: Mutex<HashSet<String>>,
}

/// A RabbitMQ connection that declares topology, publishes and pops messages like the PHP package's queue.
#[derive(Clone)]
pub struct RabbitMqQueue {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for RabbitMqQueue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RabbitMqQueue").field("settings", &self.inner.settings).finish_non_exhaustive()
    }
}

fn seconds_until(delay: Duration) -> i64 {
    // Laravel's `secondsUntil` counts whole seconds; a fraction rounds up, as in the framework's sqs driver.
    let seconds = delay.as_secs().saturating_add(u64::from(delay.subsec_nanos() > 0));
    i64::try_from(seconds).unwrap_or(i64::MAX)
}

impl RabbitMqQueue {
    /// Create the queue for the settings. A lazy connection (the default) connects on first use; otherwise this
    /// connects now.
    ///
    /// # Errors
    ///
    /// Fails when `lazy` is off and no host accepts the connection.
    pub async fn connect(settings: RabbitMqSettings) -> laravel::Result<Self> {
        let queue = Self {
            inner: Arc::new(Inner {
                settings,
                state: AsyncMutex::new(State::default()),
                queues: Mutex::default(),
                exchanges: Mutex::default(),
            }),
        };
        if !queue.inner.settings.lazy {
            queue.connection().await?;
        }
        Ok(queue)
    }

    /// The settings.
    #[must_use]
    pub fn settings(&self) -> &RabbitMqSettings {
        &self.inner.settings
    }

    /// Whether the connection is established now.
    pub async fn is_connected(&self) -> bool {
        self.inner.state.lock().await.connection.as_ref().is_some_and(|connection| connection.status().connected())
    }

    /// Close the connection to the broker. Unacknowledged messages go back to their queues.
    ///
    /// # Errors
    ///
    /// Fails when the broker can't be told.
    pub async fn close(&self) -> laravel::Result<()> {
        let mut state = self.inner.state.lock().await;
        let channels = [state.consumer.take(), state.publisher.take()];
        for channel in channels.into_iter().flatten() {
            if channel.status().connected() {
                channel.close(200, "Goodbye").await.ok();
            }
        }
        if let Some(connection) = state.connection.as_ref()
            && connection.status().connected()
        {
            // A connection that is already closing reports an invalid state, which is the outcome we want.
            if let Err(error) = connection.close(200, "Goodbye").await
                && !is_stale(&error)
            {
                return Err(broker("close the connection", &error));
            }
        }
        Ok(())
    }

    /// Drop the connection and connect again (`RabbitMQQueue::reconnect`, `RabbitMQQueue.php:807-813`).
    ///
    /// # Errors
    ///
    /// Fails when no host accepts the connection.
    pub async fn reconnect(&self) -> laravel::Result<()> {
        self.close().await.ok();
        let mut state = self.inner.state.lock().await;
        *state = State::default();
        drop(state);
        self.inner.queues.lock().unwrap_or_else(PoisonError::into_inner).clear();
        self.inner.exchanges.lock().unwrap_or_else(PoisonError::into_inner).clear();
        self.connection().await?;
        self.channel().await?;
        Ok(())
    }

    fn uri(&self, host: &HostConfig) -> AMQPUri {
        let settings = self.settings();
        let mut query = AMQPQueryString::default();
        if settings.heartbeat > Duration::ZERO {
            query.heartbeat = u16::try_from(settings.heartbeat.as_secs()).ok();
        } else {
            query.heartbeat = Some(0);
        }
        query.connection_timeout = u64::try_from(settings.connection_timeout.as_millis()).ok();
        AMQPUri {
            scheme: if settings.secure { AMQPScheme::AMQPS } else { AMQPScheme::AMQP },
            authority: AMQPAuthority {
                userinfo: AMQPUserInfo { username: host.user.clone(), password: host.password.clone() },
                host: host.host.clone(),
                port: host.port,
            },
            vhost: host.vhost.clone(),
            query,
        }
    }

    async fn connect_host(&self, host: &HostConfig) -> laravel::Result<Arc<Connection>> {
        let settings = self.settings();
        let uri = self.uri(host);
        let connector = if settings.secure { Some(crate::tls::connector(&settings.ssl)?) } else { None };
        let timeout = settings.connection_timeout;
        // The error type is lapin's `HandshakeResult`, which the connector callback must return as is.
        #[allow(clippy::result_large_err)]
        let connect = Box::new(move |uri: &AMQPUri| -> HandshakeResult {
            let address = (uri.authority.host.as_str(), uri.authority.port);
            let stream = if timeout > Duration::ZERO {
                TcpStream::connect_timeout(address, timeout)
            } else {
                TcpStream::connect(address)
            }?;
            let stream = match &connector {
                Some(connector) => stream.into_rustls(connector, &uri.authority.host)?,
                None => stream,
            };
            stream.set_nonblocking(true)?;
            Ok(stream)
        });
        let properties = ConnectionProperties::default()
            .with_connection_name(settings.connection_name.as_str().into())
            .with_executor(tokio_executor_trait::Tokio::current())
            .with_reactor(tokio_reactor_trait::Tokio::current());

        match tokio::time::timeout(
            settings.read_write_timeout.max(Duration::from_secs(1)),
            Connection::connector(uri, connect, properties),
        )
        .await
        {
            Ok(Ok(connection)) => Ok(Arc::new(connection)),
            Ok(Err(error)) => Err(broker(&format!("connect to {}:{}", host.host, host.port), &error)),
            Err(_) => Err(fail(format!("RabbitMQ: connecting to {}:{} timed out", host.host, host.port))),
        }
    }

    /// The open connection, connecting first when needed. The hosts are tried in random order, and the first that
    /// accepts wins (`AbstractConnection::create_connection`).
    ///
    /// # Errors
    ///
    /// Fails when no host accepts the connection, or when the connection dropped and `auto_reconnect` is off.
    pub async fn connection(&self) -> laravel::Result<Arc<Connection>> {
        let mut state = self.inner.state.lock().await;
        if let Some(connection) = &state.connection
            && connection.status().connected()
        {
            return Ok(Arc::clone(connection));
        }
        if state.connected_once && !self.settings().auto_reconnect {
            return Err(fail("RabbitMQ: the connection is closed and auto_reconnect is off"));
        }

        if state.connected_once {
            tracing::warn!(target: "laravel::queue", "RabbitMQ connection lost; reconnecting");
        }
        state.consumer = None;
        state.publisher = None;
        self.inner.queues.lock().unwrap_or_else(PoisonError::into_inner).clear();
        self.inner.exchanges.lock().unwrap_or_else(PoisonError::into_inner).clear();

        let mut hosts = self.settings().hosts.clone();
        fastrand::shuffle(&mut hosts);
        let mut last = fail("RabbitMQ: no hosts are configured");
        for host in &hosts {
            match self.connect_host(host).await {
                Ok(connection) => {
                    state.connection = Some(Arc::clone(&connection));
                    state.connected_once = true;
                    return Ok(connection);
                }
                Err(error) => last = error,
            }
        }
        Err(last)
    }

    /// A new channel on its own, so a failure doesn't close the main one (`createChannel`).
    ///
    /// # Errors
    ///
    /// Fails when the connection or the channel can't be opened.
    pub async fn create_channel(&self) -> laravel::Result<Channel> {
        let connection = self.connection().await?;
        self.timed("open a channel", connection.create_channel()).await
    }

    /// The consuming channel (`getChannel`), opened on first use and again after it closed.
    ///
    /// # Errors
    ///
    /// Fails when the connection or the channel can't be opened.
    pub async fn channel(&self) -> laravel::Result<Channel> {
        let connection = self.connection().await?;
        let mut state = self.inner.state.lock().await;
        if let Some(channel) = &state.consumer
            && channel.status().connected()
        {
            return Ok(channel.clone());
        }
        let channel = self.timed("open a channel", connection.create_channel()).await?;
        state.consumer = Some(channel.clone());
        Ok(channel)
    }

    async fn publisher(&self) -> laravel::Result<Channel> {
        let connection = self.connection().await?;
        let mut state = self.inner.state.lock().await;
        if let Some(channel) = &state.publisher
            && channel.status().connected()
        {
            return Ok(channel.clone());
        }
        let channel = self.timed("open a channel", connection.create_channel()).await?;
        self.timed("enable publisher confirms", channel.confirm_select(ConfirmSelectOptions::default())).await?;
        state.publisher = Some(channel.clone());
        Ok(channel)
    }

    /// Run a broker round trip with the `read_write_timeout`.
    async fn timed<T>(&self, action: &str, future: impl Future<Output = lapin::Result<T>>) -> laravel::Result<T> {
        let timeout = self.settings().read_write_timeout;
        let result = if timeout > Duration::ZERO {
            tokio::time::timeout(timeout, future)
                .await
                .map_err(|_| fail(format!("RabbitMQ: timed out trying to {action}")))?
        } else {
            future.await
        };
        result.map_err(|error| broker(action, &error))
    }

    // Names ----------------------------------------------------------------------------------------------------

    /// A queue name, or the connection's default queue (`getQueue`, `RabbitMQQueue.php:342-345`).
    #[must_use]
    pub fn get_queue(&self, queue: Option<&str>) -> String {
        queue.filter(|queue| !queue.is_empty()).unwrap_or(&self.settings().queue).to_owned()
    }

    // Topology -------------------------------------------------------------------------------------------------

    /// Whether the queue exists, checked with a passive declare on a temporary channel
    /// (`isQueueExists`, `RabbitMQQueue.php:432-456`).
    ///
    /// # Errors
    ///
    /// Fails when the broker can't be reached.
    pub async fn is_queue_exists(&self, name: Option<&str>) -> laravel::Result<bool> {
        self.retrying(|| self.is_queue_exists_once(name)).await
    }

    async fn is_queue_exists_once(&self, name: Option<&str>) -> laravel::Result<bool> {
        let name = self.get_queue(name);
        if self.inner.queues.lock().unwrap_or_else(PoisonError::into_inner).contains(&name) {
            return Ok(true);
        }
        if self.passive_declare(&name).await?.is_some() {
            self.inner.queues.lock().unwrap_or_else(PoisonError::into_inner).insert(name);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Passive-declare a queue on a temporary channel: `Some` with the queue when it exists, `None` when the broker
    /// answers 404.
    async fn passive_declare(&self, name: &str) -> laravel::Result<Option<lapin::Queue>> {
        let channel = self.create_channel().await?;
        let result = channel
            .queue_declare(
                name,
                QueueDeclareOptions { passive: true, ..QueueDeclareOptions::default() },
                FieldTable::default(),
            )
            .await;
        // A 404 already closed the temporary channel.
        if channel.status().connected() {
            channel.close(200, "Goodbye").await.ok();
        }
        match result {
            Ok(queue) => Ok(Some(queue)),
            Err(error) if is_not_found(&error) => Ok(None),
            Err(error) => Err(broker("check a queue", &error)),
        }
    }

    /// Declare a queue when not already declared (`declareQueue`, `RabbitMQQueue.php:461-480`): non-exclusive,
    /// with the given durability.
    ///
    /// # Errors
    ///
    /// Fails when the broker refuses, for example with `PRECONDITION_FAILED` for different arguments.
    pub async fn declare_queue(
        &self,
        name: &str,
        durable: bool,
        auto_delete: bool,
        arguments: &Arguments,
    ) -> laravel::Result<()> {
        if self.inner.queues.lock().unwrap_or_else(PoisonError::into_inner).contains(name) {
            return Ok(());
        }
        let channel = self.channel().await?;
        self.timed(
            "declare a queue",
            channel.queue_declare(
                name,
                QueueDeclareOptions { durable, auto_delete, ..QueueDeclareOptions::default() },
                field_table(arguments),
            ),
        )
        .await?;
        Ok(())
    }

    /// Delete a queue, only when it exists (`deleteQueue`, `RabbitMQQueue.php:488-498`).
    ///
    /// # Errors
    ///
    /// Fails when the broker can't be reached.
    pub async fn delete_queue(&self, name: &str, if_unused: bool, if_empty: bool) -> laravel::Result<()> {
        if !self.is_queue_exists(Some(name)).await? {
            return Ok(());
        }
        self.inner.queues.lock().unwrap_or_else(PoisonError::into_inner).remove(name);
        let channel = self.channel().await?;
        self.timed(
            "delete a queue",
            channel.queue_delete(name, QueueDeleteOptions { if_unused, if_empty, nowait: false }),
        )
        .await?;
        Ok(())
    }

    /// Whether the exchange exists (`isExchangeExists`, `RabbitMQQueue.php:354-376`).
    ///
    /// # Errors
    ///
    /// Fails when the broker can't be reached.
    pub async fn is_exchange_exists(&self, exchange: &str) -> laravel::Result<bool> {
        self.retrying(|| self.is_exchange_exists_once(exchange)).await
    }

    async fn is_exchange_exists_once(&self, exchange: &str) -> laravel::Result<bool> {
        if self.inner.exchanges.lock().unwrap_or_else(PoisonError::into_inner).contains(exchange) {
            return Ok(true);
        }
        let channel = self.create_channel().await?;
        let result = channel
            .exchange_declare(
                exchange,
                ExchangeKind::Custom(String::new()),
                ExchangeDeclareOptions { passive: true, ..ExchangeDeclareOptions::default() },
                FieldTable::default(),
            )
            .await;
        if channel.status().connected() {
            channel.close(200, "Goodbye").await.ok();
        }
        match result {
            Ok(()) => {
                self.inner.exchanges.lock().unwrap_or_else(PoisonError::into_inner).insert(exchange.to_owned());
                Ok(true)
            }
            Err(error) if is_not_found(&error) => Ok(false),
            Err(error) => Err(broker("check an exchange", &error)),
        }
    }

    /// Declare an exchange when not already declared (`declareExchange`, `RabbitMQQueue.php:381-402`). Unlike PHP,
    /// which declares with `nowait`, this waits for the broker's answer, so a conflicting declaration surfaces as
    /// an error and the exchange exists when this returns.
    ///
    /// # Errors
    ///
    /// Fails when the channel is unusable.
    pub async fn declare_exchange(
        &self,
        name: &str,
        kind: ExchangeKind,
        durable: bool,
        auto_delete: bool,
        arguments: &Arguments,
    ) -> laravel::Result<()> {
        if self.inner.exchanges.lock().unwrap_or_else(PoisonError::into_inner).contains(name) {
            return Ok(());
        }
        let channel = self.channel().await?;
        self.timed(
            "declare an exchange",
            channel.exchange_declare(
                name,
                kind,
                ExchangeDeclareOptions { durable, auto_delete, ..ExchangeDeclareOptions::default() },
                field_table(arguments),
            ),
        )
        .await?;
        Ok(())
    }

    /// Delete an exchange, only when it exists (`deleteExchange`, `RabbitMQQueue.php:410-423`).
    ///
    /// # Errors
    ///
    /// Fails when the broker can't be reached.
    pub async fn delete_exchange(&self, name: &str, if_unused: bool) -> laravel::Result<()> {
        if !self.is_exchange_exists(name).await? {
            return Ok(());
        }
        self.inner.exchanges.lock().unwrap_or_else(PoisonError::into_inner).remove(name);
        let channel = self.channel().await?;
        self.timed(
            "delete an exchange",
            channel.exchange_delete(name, ExchangeDeleteOptions { if_unused, nowait: false }),
        )
        .await
    }

    /// Bind a queue to an exchange (`bindQueue`, `RabbitMQQueue.php:503-514`).
    ///
    /// # Errors
    ///
    /// Fails when the broker refuses.
    pub async fn bind_queue(&self, queue: &str, exchange: &str, routing_key: &str) -> laravel::Result<()> {
        let channel = self.channel().await?;
        self.timed(
            "bind a queue",
            channel.queue_bind(queue, exchange, routing_key, QueueBindOptions::default(), FieldTable::default()),
        )
        .await
    }

    /// Declare what a publish to `destination` needs (`declareDestination`, `RabbitMQQueue.php:734-753`): the
    /// exchange when one is configured, otherwise the queue.
    async fn declare_destination(
        &self,
        destination: &str,
        exchange: &str,
        exchange_type: ExchangeKind,
    ) -> laravel::Result<()> {
        if !exchange.is_empty() {
            if !self.is_exchange_exists(exchange).await? {
                self.declare_exchange(exchange, exchange_type, true, false, &Arguments::new()).await?;
            }
            return Ok(());
        }
        if self.is_queue_exists(Some(destination)).await? {
            return Ok(());
        }
        self.declare_queue(destination, true, false, &self.settings().queue_arguments(destination)).await
    }

    /// Delete every message of a queue and return how many there were (`purge`, `RabbitMQQueue.php:519-525`).
    /// A missing queue has none.
    ///
    /// # Errors
    ///
    /// Fails when the broker can't be reached.
    pub async fn purge(&self, queue: Option<&str>) -> laravel::Result<u32> {
        self.retrying(|| self.purge_once(queue)).await
    }

    async fn purge_once(&self, queue: Option<&str>) -> laravel::Result<u32> {
        let queue = self.get_queue(queue);
        let channel = self.create_channel().await?;
        let result = channel.queue_purge(queue.as_str(), QueuePurgeOptions::default()).await;
        if channel.status().connected() {
            channel.close(200, "Goodbye").await.ok();
        }
        match result {
            Ok(count) => Ok(count),
            Err(error) if is_not_found(&error) => Ok(0),
            Err(error) => Err(broker("purge a queue", &error)),
        }
    }

    /// The number of messages ready in the queue, 0 for a missing one (`size`, `RabbitMQQueue.php:81-95`).
    ///
    /// # Errors
    ///
    /// Fails when the broker can't be reached.
    pub async fn size(&self, queue: Option<&str>) -> laravel::Result<u64> {
        self.retrying(|| self.size_once(queue)).await
    }

    async fn size_once(&self, queue: Option<&str>) -> laravel::Result<u64> {
        let queue = self.get_queue(queue);
        Ok(self.passive_declare(&queue).await?.map_or(0, |queue| u64::from(queue.message_count())))
    }

    // Publishing -----------------------------------------------------------------------------------------------

    /// Publish a payload to a queue and return its correlation id (`pushRaw`, `RabbitMQQueue.php:152-163`).
    ///
    /// # Errors
    ///
    /// Fails when the message can't be published or the broker returns it as unroutable.
    pub async fn push_raw(
        &self,
        payload: &str,
        queue: Option<&str>,
        options: PublishOptions,
    ) -> laravel::Result<Option<String>> {
        self.retrying(|| self.push_raw_once(payload, queue, &options)).await
    }

    async fn push_raw_once(
        &self,
        payload: &str,
        queue: Option<&str>,
        options: &PublishOptions,
    ) -> laravel::Result<Option<String>> {
        let (destination, exchange, exchange_type, attempts) = self.publish_properties(queue, options);
        self.declare_destination(&destination, &exchange, exchange_type).await?;
        let (properties, correlation_id) = message_properties(self.settings(), payload, attempts);
        self.publish(&exchange, &destination, payload, properties, true).await?;
        Ok(correlation_id)
    }

    /// Publish a payload that becomes available after `delay` (`laterRaw`, `RabbitMQQueue.php:186-212`): through
    /// the queue `<queue>.delay.<milliseconds>`, which dead-letters it back after its TTL.
    ///
    /// # Errors
    ///
    /// Fails when the queues can't be declared or the message can't be published.
    pub async fn later_raw(
        &self,
        delay: Duration,
        payload: &str,
        queue: Option<&str>,
        attempts: u32,
    ) -> laravel::Result<Option<String>> {
        self.retrying(|| self.later_raw_once(delay, payload, queue, attempts)).await
    }

    async fn later_raw_once(
        &self,
        delay: Duration,
        payload: &str,
        queue: Option<&str>,
        attempts: u32,
    ) -> laravel::Result<Option<String>> {
        let ttl = seconds_until(delay) * 1000;
        let options = PublishOptions { attempts, ..PublishOptions::default() };
        if ttl <= 0 {
            return self.push_raw_once(payload, queue, &options).await;
        }

        let (main, exchange, exchange_type, attempts) = self.publish_properties(queue, &options);
        self.declare_destination(&main, &exchange, exchange_type).await?;

        let queue = self.get_queue(queue);
        let destination = RabbitMqSettings::delay_queue_name(&queue, ttl);
        // Declared every time, as PHP does: a delay queue expires (`x-expires`) when it is not used.
        let channel = self.channel().await?;
        self.timed(
            "declare a delay queue",
            channel.queue_declare(
                destination.as_str(),
                QueueDeclareOptions { durable: true, ..QueueDeclareOptions::default() },
                field_table(&self.settings().delay_queue_arguments(&queue, ttl)),
            ),
        )
        .await?;

        let (properties, correlation_id) = message_properties(self.settings(), payload, attempts);
        // Published straight to the delay queue through the default exchange.
        self.publish("", &destination, payload, properties, true).await?;
        Ok(correlation_id)
    }

    /// Publish payloads in order, waiting once for the broker to confirm all of them (`bulkRaw` and
    /// `publish_batch`, `RabbitMQQueue.php:239-250`).
    ///
    /// # Errors
    ///
    /// Fails when a message can't be published or is not confirmed.
    pub async fn bulk_raw(&self, payloads: &[String], queue: Option<&str>) -> laravel::Result<()> {
        self.retrying(|| self.bulk_raw_once(payloads, queue)).await
    }

    async fn bulk_raw_once(&self, payloads: &[String], queue: Option<&str>) -> laravel::Result<()> {
        let options = PublishOptions::default();
        let (destination, exchange, exchange_type, attempts) = self.publish_properties(queue, &options);
        self.declare_destination(&destination, &exchange, exchange_type).await?;
        let channel = self.publisher().await?;
        let mut confirms = Vec::with_capacity(payloads.len());
        for payload in payloads {
            let (properties, _) = message_properties(self.settings(), payload, attempts);
            // PHP's batch publish doesn't set `mandatory`.
            let confirm = self
                .timed(
                    "publish a message",
                    channel.basic_publish(
                        exchange.as_str(),
                        destination.as_str(),
                        BasicPublishOptions::default(),
                        payload.as_bytes(),
                        properties,
                    ),
                )
                .await?;
            confirms.push(confirm);
        }
        for confirm in confirms {
            check(self.timed("confirm a message", confirm).await?)?;
        }
        Ok(())
    }

    async fn publish(
        &self,
        exchange: &str,
        destination: &str,
        payload: &str,
        properties: lapin::BasicProperties,
        mandatory: bool,
    ) -> laravel::Result<()> {
        let channel = self.publisher().await?;
        let confirm = self
            .timed(
                "publish a message",
                channel.basic_publish(
                    exchange,
                    destination,
                    BasicPublishOptions { mandatory, ..BasicPublishOptions::default() },
                    payload.as_bytes(),
                    properties,
                ),
            )
            .await?;
        check(self.timed("confirm a message", confirm).await?)
    }

    /// (`publishProperties`, `RabbitMQQueue.php:758-768`)
    fn publish_properties(&self, queue: Option<&str>, options: &PublishOptions) -> (String, String, ExchangeKind, u32) {
        let queue = self.get_queue(queue);
        let destination = self.settings().routing_key(&queue);
        let exchange = self.settings().resolve_exchange(options.exchange.as_deref());
        let exchange_type = self.settings().resolve_exchange_type(options.exchange_type.as_deref());
        (destination, exchange, exchange_type, options.attempts)
    }

    /// Run `operation`, and once more after a reconnect when the first try failed on a dead connection or channel
    /// and `auto_reconnect` is on.
    async fn retrying<T, F, Fut>(&self, operation: F) -> laravel::Result<T>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = laravel::Result<T>>,
    {
        match operation().await {
            Ok(value) => Ok(value),
            Err(error) if self.settings().auto_reconnect && is_stale_error(&error) => {
                tracing::warn!(target: "laravel::queue", %error, "RabbitMQ call failed on a stale connection; retrying once");
                self.forget_channels().await;
                operation().await
            }
            Err(error) => Err(error),
        }
    }

    async fn forget_channels(&self) {
        let mut state = self.inner.state.lock().await;
        state.consumer = None;
        state.publisher = None;
        self.inner.queues.lock().unwrap_or_else(PoisonError::into_inner).clear();
        self.inner.exchanges.lock().unwrap_or_else(PoisonError::into_inner).clear();
    }

    async fn get_once(&self, name: &str) -> laravel::Result<Option<(Channel, lapin::message::BasicGetMessage)>> {
        let channel = self.channel().await?;
        match channel.basic_get(name, BasicGetOptions { no_ack: false }).await {
            Ok(message) => Ok(message.map(|message| (channel, message))),
            Err(error) if is_not_found(&error) => {
                // The queue was deleted after the check; the broker closed the channel.
                self.inner.queues.lock().unwrap_or_else(PoisonError::into_inner).remove(name);
                Ok(None)
            }
            Err(error) => Err(broker("get a message", &error)),
        }
    }

    // Consuming ------------------------------------------------------------------------------------------------

    /// Get the next message of a queue without waiting (`pop`, `RabbitMQQueue.php:257-299`, which uses
    /// `basic_get`). A missing queue has no messages.
    ///
    /// # Errors
    ///
    /// Fails when the broker can't be reached.
    pub async fn pop(&self, queue: Option<&str>) -> laravel::Result<Option<RabbitMqJob>> {
        self.retrying(|| self.pop_once(queue)).await
    }

    async fn pop_once(&self, queue: Option<&str>) -> laravel::Result<Option<RabbitMqJob>> {
        let name = self.get_queue(queue);
        // A `basic_get` on a missing queue makes the broker close the channel, and with it the acknowledgements of
        // the jobs this worker is running. Check on a temporary channel first, as `isQueueExists` does.
        if !self.is_queue_exists(Some(&name)).await? {
            return Ok(None);
        }

        let received = self.get_once(&name).await?;

        Ok(received.map(|(channel, message)| {
            let delivery = message.delivery;
            // A redelivered message went back to its queue unacknowledged: a reservation that lapsed, which the
            // framework counts as an attempt.
            let attempts = header_attempts(&delivery.properties) + 1 + u32::from(delivery.redelivered);
            let correlation_id = delivery.properties.correlation_id().as_ref().map(ToString::to_string);
            RabbitMqJob::new(
                self.clone(),
                channel,
                delivery.delivery_tag,
                name.clone(),
                String::from_utf8_lossy(&delivery.data).into_owned(),
                attempts,
                correlation_id,
                delivery.redelivered,
            )
        }))
    }
}

fn check(confirmation: Confirmation) -> laravel::Result<()> {
    match confirmation {
        Confirmation::Ack(None) | Confirmation::NotRequested => Ok(()),
        Confirmation::Ack(Some(returned)) => Err(fail(format!(
            "RabbitMQ returned the message as unroutable ({} {}): is the queue or exchange bound?",
            returned.reply_code, returned.reply_text
        ))),
        Confirmation::Nack(_) => Err(fail("RabbitMQ refused the message (nack)")),
    }
}
