//! PHP interoperability: the real `vladimir-yuldashev/laravel-queue-rabbitmq` v15.0.2 (php-amqplib v3.7.4) and this
//! crate share one broker without `PRECONDITION_FAILED`, declare identical queues, and read each other's messages
//! (envelope: attempts header, correlation id, delay queues).
//!
//! The PHP side runs in its own container, so the scenario is split into phases that `scripts/php-interop.sh`
//! runs in order, alternating with PHP steps (`tests/php/interop.php`). The phases are `#[ignore]`d for a plain
//! `cargo test`, because they need the PHP steps in between; the script runs them with `--ignored`.
//!
//! PHP sets only what `RabbitMQQueue.php` sets, so what PHP-declared queues look like is the PHP package's own
//! answer, not an assumption made in this crate.
#![allow(missing_docs)]

mod common;

use std::collections::BTreeMap;
use std::time::Duration;

use common::{Management, Transport, eventually, settings};
use laravel::queue::ReservedJob;
use laravel_queue_rabbitmq::topology::{Arguments, field_table};
use laravel_queue_rabbitmq::{PublishOptions, RabbitMqQueue, RabbitMqSettings};
use serde_json::{Value, json};

/// The delay PHP and Rust use, in milliseconds. A delay queue expires after twice its delay without use
/// (`x-expires`), and the phases take a few seconds each, so the delay is long enough for the queue to outlive them.
const DELAY_MS: i64 = 20_000;

fn prefix() -> String {
    std::env::var("LQR_INTEROP_PREFIX").expect("run through scripts/php-interop.sh")
}

fn php_output(step: &str) -> Value {
    let path = format!("tests/php/out/{step}.json");
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path}: {error}"));
    serde_json::from_str(text.lines().last().expect("a line of output")).expect("JSON from PHP")
}

fn options_settings() -> RabbitMqSettings {
    let mut settings = settings(Transport::Plain);
    settings.prioritize_delayed = true;
    settings.queue_max_priority = 4;
    settings.reroute_failed = true;
    settings
}

fn quorum_settings() -> RabbitMqSettings {
    let mut settings = settings(Transport::Plain);
    settings.quorum = true;
    settings
}

/// The settings that make the same queues as the PHP variant of the same name.
fn variant(name: &str) -> RabbitMqSettings {
    match name {
        "options" => options_settings(),
        "quorum" => quorum_settings(),
        _ => settings(Transport::Plain),
    }
}

/// A queue's declaration as the broker reports it, with the queue's own name replaced so queues made by PHP and
/// Rust compare equal.
async fn shape(management: &Management, queue: &str) -> Value {
    let definition = management.queue(queue).await.unwrap_or_else(|| panic!("queue `{queue}` should exist"));
    let mut arguments = management.queue_arguments(queue).await;
    // `x-dead-letter-routing-key` holds the queue's own name (or `<name>.failed`).
    if let Some(object) = arguments.as_object_mut() {
        for value in object.values_mut() {
            if let Some(text) = value.as_str() {
                let base = queue.split(".delay.").next().unwrap_or(queue);
                *value = Value::String(text.replace(base, "<queue>"));
            }
        }
    }
    json!({
        "durable": definition["durable"],
        "auto_delete": definition["auto_delete"],
        "exclusive": definition["exclusive"],
        "type": definition["type"],
        "arguments": arguments,
    })
}

fn rust_arguments(settings: &RabbitMqSettings, queue: &str, delay: Option<i64>) -> Arguments {
    delay.map_or_else(|| settings.queue_arguments(queue), |ttl| settings.delay_queue_arguments(queue, ttl))
}

/// Declare with the Rust arguments: the broker refuses with PRECONDITION_FAILED unless they are equivalent to
/// the existing declaration (same keys, values and value types).
async fn redeclare(settings: &RabbitMqSettings, queue: &str, delay: Option<i64>) {
    let rabbit = RabbitMqQueue::connect(settings.clone()).await.unwrap();
    let (name, arguments) = delay.map_or_else(
        || (queue.to_owned(), rust_arguments(settings, queue, None)),
        |ttl| (format!("{queue}.delay.{ttl}"), rust_arguments(settings, queue, Some(ttl))),
    );
    // Never goes through the "known queue" shortcut: a fresh instance declares for real.
    rabbit
        .declare_queue(&name, true, false, &arguments)
        .await
        .unwrap_or_else(|error| panic!("redeclaring `{name}` with Rust's arguments: {error}"));
    let _ = field_table(&arguments);
}

// Phase 1: PHP declared `<p>-php` (default), `<p>-opt` (options) and `<p>-quo` (quorum), each with a message and a
// delayed message. Rust reads them, declares the same queues again (the broker checks equivalence), and declares
// its own `<p>-rust` (default) and `<p>-ropt` (options) first, for PHP to redeclare.
#[tokio::test]
#[ignore = "run by scripts/php-interop.sh, after PHP declared its queues"]
async fn phase_1_rust_reads_and_redeclares_what_php_declared_and_declares_its_own() {
    let p = prefix();
    let management = Management::new();

    for (suffix, name) in [("php", "default"), ("opt", "options"), ("quo", "quorum")] {
        let queue = format!("{p}-{suffix}");
        let settings = variant(name);

        // The PHP-declared queue has the arguments Rust computes for the same options (as the broker reports them).
        let expected: BTreeMap<String, Value> = field_json(&rust_arguments(&settings, &queue, None));
        let mut actual = management.queue_arguments(&queue).await;
        if actual["x-queue-type"] == "classic" {
            actual.as_object_mut().unwrap().remove("x-queue-type");
        }
        assert_eq!(
            serde_json::to_value(&expected).unwrap(),
            actual,
            "main queue of the `{name}` variant: Rust computes what PHP declared"
        );
        let delay = format!("{queue}.delay.20000");
        assert_eq!(
            serde_json::to_value(field_json(&rust_arguments(&settings, &queue, Some(DELAY_MS)))).unwrap(),
            management.queue_arguments(&delay).await,
            "delay queue of the `{name}` variant"
        );

        redeclare(&settings, &queue, None).await;
        redeclare(&settings, &queue, Some(DELAY_MS)).await;

        // Read the PHP message: its envelope is understood.
        let rabbit = RabbitMqQueue::connect(settings.clone()).await.unwrap();
        let job = rabbit.pop(Some(&queue)).await.unwrap().expect("PHP's message");
        assert_eq!(job.job_id(), Some("php-main"));
        assert_eq!(job.attempts(), 1);
        let body: Value = serde_json::from_str(job.payload()).unwrap();
        assert_eq!(body["data"]["from"], "php");
        job.delete().await.unwrap();
    }

    // Rust declares first.
    for (suffix, name) in [("rust", "default"), ("ropt", "options")] {
        let queue = format!("{p}-{suffix}");
        let rabbit = RabbitMqQueue::connect(variant(name)).await.unwrap();
        let body = json!({"id": "rust-main", "job": "x", "data": {"from": "rust"}}).to_string();
        // A message that has been through two attempts, as after two releases.
        rabbit
            .push_raw(&body, Some(&queue), PublishOptions { attempts: 2, ..PublishOptions::default() })
            .await
            .unwrap();
        rabbit
            .later_raw(
                Duration::from_millis(20_000),
                &json!({"id": "rust-delayed", "job": "x"}).to_string(),
                Some(&queue),
                0,
            )
            .await
            .unwrap();
    }

    // Queues declared by PHP and by Rust for the same options have the same shape.
    for (php, rust, delay) in
        [("php", "rust", ""), ("opt", "ropt", ""), ("php", "rust", ".delay.20000"), ("opt", "ropt", ".delay.20000")]
    {
        let php_shape = shape(&management, &format!("{p}-{php}{delay}")).await;
        let rust_shape = shape(&management, &format!("{p}-{rust}{delay}")).await;
        assert_eq!(php_shape, rust_shape, "{php} vs {rust}{delay}");
    }
}

// Phase 3 (after PHP redeclared Rust's queues, read and released Rust's attempts-2 message, and pushed): Rust
// reads what PHP left in `<p>-rust`.
#[tokio::test]
#[ignore = "run by scripts/php-interop.sh, after PHP worked on the Rust-declared queues"]
async fn phase_2_rust_reads_what_php_released_and_pushed() {
    let p = prefix();
    let queue = format!("{p}-rust");

    // PHP's own view of Rust's message: header `laravel.attempts = 2` is attempts 3 for PHP.
    let released = php_output("php-release");
    assert_eq!(released["found"], true);
    assert_eq!(released["id"], "rust-main");
    assert_eq!(released["attempts"], 3);
    assert_eq!(php_output("php-redeclare-rust")["redeclared"], true);
    assert_eq!(php_output("php-redeclare-ropt")["redeclared"], true);

    let rabbit = RabbitMqQueue::connect(settings(Transport::Plain)).await.unwrap();
    // Four messages end up in the queue: PHP's released one (Rust's attempts-2 message, which PHP re-published with
    // `attempts()` = 3 as the new header, so Rust sees attempts 4), PHP's pushed one, and both delayed ones (Rust's
    // through its own delay queue, PHP's through the delay queue Rust declared). The delayed pair arrives after
    // 20 s, in no fixed order relative to the others.
    assert!(
        eventually(45, || async { rabbit.size(Some(&queue)).await.unwrap() == 4 }).await,
        "all four messages should arrive"
    );
    let mut seen = BTreeMap::new();
    while let Some(job) = rabbit.pop(Some(&queue)).await.unwrap() {
        seen.insert(job.job_id().unwrap().to_owned(), job.attempts());
        job.delete().await.unwrap();
    }
    assert_eq!(
        seen,
        BTreeMap::from([
            ("php-delayed-2".to_owned(), 1),
            ("php-pushed".to_owned(), 1),
            ("rust-delayed".to_owned(), 1),
            ("rust-main".to_owned(), 4),
        ])
    );
}

fn field_json(arguments: &Arguments) -> BTreeMap<String, Value> {
    use lapin::types::AMQPValue;
    arguments
        .iter()
        .map(|(key, value)| {
            let json = match value {
                AMQPValue::LongString(text) => json!(text.to_string()),
                AMQPValue::LongInt(number) => json!(number),
                AMQPValue::LongLongInt(number) => json!(number),
                other => panic!("unexpected argument {other:?}"),
            };
            (key.clone(), json)
        })
        .collect()
}
