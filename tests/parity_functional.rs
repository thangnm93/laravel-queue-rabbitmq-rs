//! Port of upstream `tests/Functional/RabbitMQQueueTest.php` and `tests/Functional/TestCase.php` (v15.0.2).
//!
//! PHP builds five named connections from config arrays and reads protected members by reflection. Here each
//! connection is [`RabbitMqSettings::from_lookup`] over the equivalent variables: `options` sets every option,
//! `empty` sets them all to `""`, `null` leaves them unset, and `quorum` sets the quorum variant.
#![allow(missing_docs)]

mod common;

use std::collections::HashMap;

use common::{Transport, host, queue, unique};
use lapin::ExchangeKind;
use lapin::types::AMQPValue;
use laravel_queue_rabbitmq::topology::{Arguments, int};
use laravel_queue_rabbitmq::{RabbitMqDriver, RabbitMqSettings};

fn lookup(pairs: &[(&str, &str)]) -> RabbitMqSettings {
    let map = pairs.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect::<HashMap<_, _>>();
    RabbitMqSettings::from_lookup(|key| map.get(key).cloned())
}

fn options_pairs() -> Vec<(&'static str, &'static str)> {
    vec![
        ("RABBITMQ_QUEUE", "order"),
        ("RABBITMQ_PRIORITIZE_DELAYED", "true"),
        ("RABBITMQ_QUEUE_MAX_PRIORITY", "20"),
        ("RABBITMQ_EXCHANGE", "application-x"),
        ("RABBITMQ_EXCHANGE_TYPE", "topic"),
        ("RABBITMQ_EXCHANGE_ROUTING_KEY", "process.%s"),
        ("RABBITMQ_REROUTE_FAILED", "true"),
        ("RABBITMQ_FAILED_EXCHANGE", "failed-exchange"),
        ("RABBITMQ_FAILED_ROUTING_KEY", "application-x.%s.failed"),
    ]
}

fn default() -> RabbitMqSettings {
    lookup(&[("RABBITMQ_QUEUE", "order")])
}

fn with_options() -> RabbitMqSettings {
    lookup(&options_pairs())
}

fn with_options_empty() -> RabbitMqSettings {
    lookup(&[
        ("RABBITMQ_QUEUE", "order"),
        ("RABBITMQ_PRIORITIZE_DELAYED", ""),
        ("RABBITMQ_QUEUE_MAX_PRIORITY", ""),
        ("RABBITMQ_EXCHANGE", ""),
        ("RABBITMQ_EXCHANGE_TYPE", ""),
        ("RABBITMQ_EXCHANGE_ROUTING_KEY", ""),
        ("RABBITMQ_REROUTE_FAILED", ""),
        ("RABBITMQ_FAILED_EXCHANGE", ""),
        ("RABBITMQ_FAILED_ROUTING_KEY", ""),
        ("RABBITMQ_QUORUM", ""),
    ])
}

fn with_options_null() -> RabbitMqSettings {
    lookup(&[("RABBITMQ_QUEUE", "order")])
}

fn with_quorum_options() -> RabbitMqSettings {
    let mut pairs = options_pairs();
    pairs.retain(|(key, _)| !matches!(*key, "RABBITMQ_PRIORITIZE_DELAYED" | "RABBITMQ_QUEUE_MAX_PRIORITY"));
    pairs.push(("RABBITMQ_QUORUM", "true"));
    lookup(&pairs)
}

// RabbitMQQueueTest::testConnection
#[tokio::test]
async fn connection() {
    for settings in [default(), with_options(), with_options_empty()] {
        let settings = settings.host(host(Transport::Plain));
        assert!(RabbitMqDriver::connect(settings).await.is_ok());
    }
}

// RabbitMQQueueTest::testConfigRerouteFailed
#[test]
fn config_reroute_failed() {
    assert!(!default().reroute_failed);
    assert!(with_options().reroute_failed);
    assert!(!with_options_empty().reroute_failed);
    assert!(!with_options_null().reroute_failed);
}

// RabbitMQQueueTest::testConfigPrioritizeDelayed
#[test]
fn config_prioritize_delayed() {
    assert!(!default().prioritize_delayed);
    assert!(with_options().prioritize_delayed);
    assert!(!with_options_empty().prioritize_delayed);
    assert!(!with_options_null().prioritize_delayed);
}

// RabbitMQQueueTest::testQueueMaxPriority
#[test]
fn queue_max_priority() {
    assert_eq!(default().queue_max_priority, 2);
    assert_eq!(with_options().queue_max_priority, 20);
    assert_eq!(with_options_empty().queue_max_priority, 2);
    assert_eq!(with_options_null().queue_max_priority, 2);
    // `setQueueMaxPriority` only accepts integers above 1.
    assert_eq!(default().queue_max_priority("1").queue_max_priority, 2);
    assert_eq!(default().queue_max_priority("abc").queue_max_priority, 2);
}

// RabbitMQQueueTest::testConfigExchangeType
#[test]
fn config_exchange_type() {
    let queue = default();
    assert_eq!(queue.resolve_exchange_type(None), ExchangeKind::Direct);
    assert_eq!(queue.resolve_exchange_type(Some("")), ExchangeKind::Direct);
    assert_eq!(queue.resolve_exchange_type(Some("topic")), ExchangeKind::Topic);

    let queue = with_options();
    assert_eq!(queue.resolve_exchange_type(None), ExchangeKind::Topic);
    assert_eq!(queue.resolve_exchange_type(Some("direct")), ExchangeKind::Direct);

    assert_eq!(with_options_empty().resolve_exchange_type(None), ExchangeKind::Direct);
    assert_eq!(with_options_null().resolve_exchange_type(None), ExchangeKind::Direct);

    // An unknown type falls back to direct.
    let unknown = with_options_null().exchange_type("unknown");
    assert_eq!(unknown.resolve_exchange_type(None), ExchangeKind::Direct);
}

// RabbitMQQueueTest::testExchange
#[test]
fn exchange() {
    let queue = default();
    assert_eq!(queue.resolve_exchange(Some("test")), "test");
    assert_eq!(queue.resolve_exchange(Some("")), "");
    assert_eq!(queue.resolve_exchange(None), "");

    let queue = with_options();
    assert_eq!(queue.resolve_exchange(None), "application-x");
    assert_eq!(queue.resolve_exchange(Some("test")), "test");
    assert_eq!(queue.resolve_exchange(Some("")), "");

    for queue in [with_options_empty(), with_options_null()] {
        assert_eq!(queue.resolve_exchange(None), "");
        assert_eq!(queue.resolve_exchange(Some("test")), "test");
        assert_eq!(queue.resolve_exchange(Some("")), "");
    }
}

// RabbitMQQueueTest::testFailedExchange
#[test]
fn failed_exchange() {
    let queue = default();
    assert_eq!(queue.resolve_failed_exchange(Some("test")), "test");
    assert_eq!(queue.resolve_failed_exchange(Some("")), "");
    assert_eq!(queue.resolve_failed_exchange(None), "");

    let queue = with_options();
    assert_eq!(queue.resolve_failed_exchange(None), "failed-exchange");
    assert_eq!(queue.resolve_failed_exchange(Some("test")), "test");
    assert_eq!(queue.resolve_failed_exchange(Some("")), "");

    for queue in [with_options_empty(), with_options_null()] {
        assert_eq!(queue.resolve_failed_exchange(None), "");
        assert_eq!(queue.resolve_failed_exchange(Some("test")), "test");
        assert_eq!(queue.resolve_failed_exchange(Some("")), "");
    }
}

// RabbitMQQueueTest::testRoutingKey
#[test]
fn routing_key() {
    let queue = default();
    assert_eq!(queue.routing_key("test"), "test");
    assert_eq!(queue.routing_key(".test"), "test");
    assert_eq!(queue.routing_key(""), "");

    assert_eq!(with_options().routing_key("test"), "process.test");
    assert_eq!(with_options_empty().routing_key("test"), "test");

    let queue = with_options_null();
    assert_eq!(queue.routing_key("test"), "test");
    let queue = queue.exchange_routing_key(".an.alternate.routing-key");
    assert_eq!(queue.routing_key("test"), "an.alternate.routing-key");
}

// RabbitMQQueueTest::testFailedRoutingKey
#[test]
fn failed_routing_key() {
    let queue = default();
    assert_eq!(queue.failed_routing_key_for("test"), "test.failed");
    assert_eq!(queue.failed_routing_key_for(".test"), "test.failed");
    assert_eq!(queue.failed_routing_key_for(""), "failed");

    assert_eq!(with_options().failed_routing_key_for("test"), "application-x.test.failed");
    assert_eq!(with_options_empty().failed_routing_key_for("test"), "test.failed");

    let queue = with_options_null();
    assert_eq!(queue.failed_routing_key_for("test"), "test.failed");
    let queue = queue.failed_routing_key(".an.alternate.routing-key");
    assert_eq!(queue.failed_routing_key_for("test"), "an.alternate.routing-key");
}

// RabbitMQQueueTest::testConfigQuorum
#[test]
fn config_quorum() {
    assert!(!default().quorum);
    assert!(!with_options().quorum);
    assert!(!with_options_empty().quorum);
    assert!(!with_options_null().quorum);
    assert!(with_quorum_options().quorum);
}

// RabbitMQQueueTest::testDeclareDeleteExchange
#[tokio::test]
async fn declare_delete_exchange() {
    let queue = queue(Transport::Plain).await;
    let name = unique("exchange");

    assert!(!queue.is_exchange_exists(&name).await.unwrap());

    queue.declare_exchange(&name, ExchangeKind::Direct, true, false, &Arguments::new()).await.unwrap();
    assert!(queue.is_exchange_exists(&name).await.unwrap());

    queue.delete_exchange(&name, false).await.unwrap();
    assert!(!queue.is_exchange_exists(&name).await.unwrap());
}

// RabbitMQQueueTest::testDeclareDeleteQueue
#[tokio::test]
async fn declare_delete_queue() {
    let queue = queue(Transport::Plain).await;
    let name = unique("queue");

    assert!(!queue.is_queue_exists(Some(&name)).await.unwrap());

    queue.declare_queue(&name, true, false, &Arguments::new()).await.unwrap();
    assert!(queue.is_queue_exists(Some(&name)).await.unwrap());

    queue.delete_queue(&name, false, false).await.unwrap();
    assert!(!queue.is_queue_exists(Some(&name)).await.unwrap());
}

// RabbitMQQueueTest::testQueueArguments (keys and values, in order)
#[test]
fn queue_arguments() {
    let name = unique("args");

    assert_eq!(default().queue_arguments(&name), Arguments::new());

    let long = |value: &str| AMQPValue::LongString(value.into());
    assert_eq!(
        with_options().queue_arguments(&name),
        vec![
            ("x-max-priority".to_owned(), int(20)),
            ("x-dead-letter-exchange".to_owned(), long("failed-exchange")),
            ("x-dead-letter-routing-key".to_owned(), long(&format!("application-x.{name}.failed"))),
        ]
    );
    assert_eq!(
        with_quorum_options().queue_arguments(&name),
        vec![
            ("x-dead-letter-exchange".to_owned(), long("failed-exchange")),
            ("x-dead-letter-routing-key".to_owned(), long(&format!("application-x.{name}.failed"))),
            ("x-queue-type".to_owned(), long("quorum")),
        ]
    );
    assert_eq!(with_options_empty().queue_arguments(&name), Arguments::new());
}

// RabbitMQQueueTest::testDelayQueueArguments
#[test]
fn delay_queue_arguments() {
    let name = unique("delay-args");
    let ttl = 12_000;
    let long = |value: &str| AMQPValue::LongString(value.into());

    for (settings, exchange, routing_key) in [
        (default(), String::new(), name.clone()),
        (with_options(), "application-x".to_owned(), format!("process.{name}")),
        (with_options_empty(), String::new(), name.clone()),
    ] {
        assert_eq!(
            settings.delay_queue_arguments(&name, ttl),
            vec![
                ("x-dead-letter-exchange".to_owned(), long(&exchange)),
                ("x-dead-letter-routing-key".to_owned(), long(&routing_key)),
                ("x-message-ttl".to_owned(), int(ttl)),
                ("x-expires".to_owned(), int(ttl * 2)),
            ]
        );
    }
}

// Functional\TestCase::testConnectChannel
#[tokio::test]
async fn connect_channel() {
    let queue = queue(Transport::Plain).await;
    assert!(!queue.is_connected().await);

    let channel = queue.channel().await.unwrap();
    assert!(queue.is_connected().await);
    // The same channel is reused (PHP: `assertSame($channel, $queue->channel)`).
    assert_eq!(channel.id(), queue.channel().await.unwrap().id());
    assert!(channel.status().connected());
}

// Functional\TestCase::testReconnect
#[tokio::test]
async fn reconnect() {
    let queue = queue(Transport::Plain).await;
    assert!(!queue.is_connected().await);

    let channel = queue.channel().await.unwrap();
    assert!(queue.is_connected().await);
    assert_eq!(channel.id(), queue.channel().await.unwrap().id());

    queue.close().await.unwrap();
    assert!(!queue.is_connected().await);

    queue.reconnect().await.unwrap();
    assert!(queue.is_connected().await);
    assert!(queue.channel().await.unwrap().status().connected());
}
