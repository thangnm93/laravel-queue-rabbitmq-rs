//! Beyond PHP parity: topology and message properties exactly as the PHP package declares them, and the
//! guarantees a real worker needs (at-least-once delivery, publisher confirms, recovery, ordering, concurrency).
#![allow(missing_docs)]

mod common;

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{Management, Transport, driver, eventually, pause, payload, queue, settings, unique};
use lapin::ExchangeKind;
use laravel::queue::{Driver, Failed, Reservation, ReservedJob};
use laravel_queue_rabbitmq::topology::Arguments;
use laravel_queue_rabbitmq::{HostConfig, PublishOptions, RabbitMqDriver, RabbitMqQueue, RabbitMqSettings};
use serde_json::json;

fn names(name: &str) -> Vec<String> {
    vec![name.to_owned()]
}

// Topology -----------------------------------------------------------------------------------------------------

#[tokio::test]
async fn the_main_queue_is_declared_like_php_declares_it() {
    // Default config: no queue options, so no arguments (RabbitMQQueue.php:632-654).
    let queue = queue(Transport::Plain).await;
    let management = Management::new();
    let name = unique("topology");

    queue.push_raw(&payload("a"), Some(&name), PublishOptions::default()).await.unwrap();

    let definition = management.queue(&name).await.expect("declared");
    assert_eq!(definition["durable"], true);
    assert_eq!(definition["auto_delete"], false);
    assert_eq!(definition["exclusive"], false);
    assert_eq!(definition["type"], "classic");
    assert_eq!(management.queue_arguments(&name).await, json!({}));
    queue.purge(Some(&name)).await.unwrap();
    queue.delete_queue(&name, false, false).await.unwrap();
}

#[tokio::test]
async fn a_delay_queue_is_named_and_declared_like_php_does() {
    let queue = queue(Transport::Plain).await;
    let management = Management::new();
    let name = unique("delay-topology");

    queue.later_raw(Duration::from_secs(30), &payload("a"), Some(&name), 0).await.unwrap();

    // The main queue exists, and the delay queue is `<queue>.delay.<ms>` (RabbitMQQueue.php:202).
    assert!(management.queue(&name).await.is_some());
    let delay = format!("{name}.delay.30000");
    let definition = management.queue(&delay).await.expect("the delay queue");
    assert_eq!(definition["durable"], true);
    assert_eq!(definition["auto_delete"], false);
    assert_eq!(
        management.queue_arguments(&delay).await,
        json!({
            "x-dead-letter-exchange": "",
            "x-dead-letter-routing-key": name,
            "x-message-ttl": 30000,
            "x-expires": 60000,
        })
    );
    queue.purge(Some(&delay)).await.unwrap();
    queue.delete_queue(&delay, false, false).await.unwrap();
    queue.delete_queue(&name, false, false).await.unwrap();
}

#[tokio::test]
async fn published_messages_carry_the_properties_php_sets() {
    // createMessage, RabbitMQQueue.php:546-586.
    let queue = queue(Transport::Plain).await;
    let management = Management::new();
    let name = unique("properties");
    let id = unique("id");

    let correlation = queue
        .push_raw(&payload(&id), Some(&name), PublishOptions { attempts: 3, ..PublishOptions::default() })
        .await
        .unwrap();
    assert_eq!(correlation.as_deref(), Some(id.as_str()));

    let messages = management.peek(&name, 1).await;
    let properties = &messages[0]["properties"];
    assert_eq!(properties["content_type"], "application/json");
    assert_eq!(properties["delivery_mode"], 2);
    assert_eq!(properties["correlation_id"], id.as_str());
    assert_eq!(properties["headers"]["laravel"]["attempts"], 3);
    assert!(properties.get("priority").is_none(), "no priority without prioritize_delayed");

    // A payload without an id has no correlation id.
    let raw = unique("raw");
    queue.push_raw("not json", Some(&raw), PublishOptions::default()).await.unwrap();
    let messages = management.peek(&raw, 1).await;
    assert!(messages[0]["properties"].get("correlation_id").is_none());
    assert_eq!(messages[0]["properties"]["headers"]["laravel"]["attempts"], 0);

    for queue_name in [&name, &raw] {
        queue.purge(Some(queue_name)).await.unwrap();
        queue.delete_queue(queue_name, false, false).await.unwrap();
    }
}

#[tokio::test]
async fn prioritize_delayed_declares_a_priority_queue_and_prioritizes_by_attempts() {
    let mut settings = settings(Transport::Plain);
    settings.prioritize_delayed = true;
    settings.queue_max_priority = 5;
    let queue = RabbitMqQueue::connect(settings).await.unwrap();
    let management = Management::new();
    let name = unique("priority");

    let attempts = |attempts| PublishOptions { attempts, ..PublishOptions::default() };
    queue.push_raw(&payload("low"), Some(&name), attempts(0)).await.unwrap();
    queue.push_raw(&payload("high"), Some(&name), attempts(4)).await.unwrap();
    queue.push_raw(&payload("mid"), Some(&name), attempts(2)).await.unwrap();

    assert_eq!(management.queue_arguments(&name).await, json!({"x-max-priority": 5}));

    pause(1).await;
    let order = {
        let mut order = Vec::new();
        while let Some(job) = queue.pop(Some(&name)).await.unwrap() {
            order.push(job.job_id().unwrap().to_owned());
            job.delete().await.unwrap();
        }
        order
    };
    assert_eq!(order, ["high", "mid", "low"]);
    queue.delete_queue(&name, false, false).await.unwrap();
}

#[tokio::test]
async fn quorum_queues_are_declared_without_priority_and_work_end_to_end() {
    let mut settings = settings(Transport::Plain);
    settings.quorum = true;
    settings.prioritize_delayed = true; // ignored for quorum queues, as in PHP
    let driver = RabbitMqDriver::connect(settings).await.unwrap();
    let management = Management::new();
    let name = unique("quorum");

    driver.push(&name, payload("a"), Duration::ZERO).await.unwrap();

    let arguments = management.queue_arguments(&name).await;
    assert_eq!(arguments, json!({"x-queue-type": "quorum"}));

    let job = driver.reserve(&names(&name)).await.unwrap().expect("a job");
    assert_eq!(job.attempts(), 1);
    // Release goes through a classic delay queue that dead-letters back into the quorum queue.
    job.release(Duration::from_secs(1)).await.unwrap();
    assert!(
        eventually(10, || async { driver.queue().size(Some(&name)).await.unwrap() == 1 }).await,
        "the released job returns to the quorum queue"
    );
    let job = driver.reserve(&names(&name)).await.unwrap().expect("a job");
    assert_eq!(job.attempts(), 2);
    job.delete().await.unwrap();
    driver.queue().delete_queue(&name, false, false).await.unwrap();
}

#[tokio::test]
async fn failed_messages_are_dead_lettered_when_reroute_failed_is_on() {
    let name = unique("reroute");
    let failed = format!("{name}.failed");
    let mut settings = settings(Transport::Plain);
    settings.reroute_failed = true; // failed_exchange "" and "%s.failed", the PHP defaults
    let driver = RabbitMqDriver::connect(settings).await.unwrap();
    let management = Management::new();
    // As with PHP, the failed queue is declared by the operator (`rabbitmq:queue-declare`).
    driver.queue().declare_queue(&failed, true, false, &Arguments::new()).await.unwrap();

    driver.push(&name, payload("a"), Duration::ZERO).await.unwrap();
    assert_eq!(
        management.queue_arguments(&name).await,
        json!({"x-dead-letter-exchange": "", "x-dead-letter-routing-key": failed})
    );

    let job = driver.reserve(&names(&name)).await.unwrap().expect("a job");
    assert_eq!(job.fail(&laravel::abort_with(500, "boom")).await.unwrap(), Failed::Removed);

    assert!(eventually(5, || async { driver.queue().size(Some(&failed)).await.unwrap() == 1 }).await);
    assert_eq!(driver.queue().size(Some(&name)).await.unwrap(), 0);
    let dead = driver.reserve(std::slice::from_ref(&failed)).await.unwrap().expect("the dead-lettered message");
    assert_eq!(dead.job_id(), Some("a"));
    dead.delete().await.unwrap();
    for queue_name in [&name, &failed] {
        driver.queue().delete_queue(queue_name, false, false).await.unwrap();
    }
}

#[tokio::test]
async fn failing_without_reroute_drops_the_message() {
    let driver = driver(Transport::Plain).await;
    let name = unique("no-reroute");
    driver.push(&name, payload("a"), Duration::ZERO).await.unwrap();

    let job = driver.reserve(&names(&name)).await.unwrap().expect("a job");
    job.fail(&laravel::abort_with(500, "boom")).await.unwrap();

    pause(1).await;
    assert_eq!(driver.queue().size(Some(&name)).await.unwrap(), 0);
    assert!(driver.queue().size(Some(&format!("{name}.failed"))).await.unwrap() == 0);
    driver.queue().delete_queue(&name, false, false).await.unwrap();
}

#[tokio::test]
async fn a_configured_exchange_routes_by_the_routing_key_format() {
    let exchange = unique("exchange");
    let name = unique("routed");
    let mut settings = settings(Transport::Plain);
    settings.exchange = exchange.clone();
    settings.exchange_type = "topic".into();
    settings.exchange_routing_key = "process.%s".into();
    let queue = RabbitMqQueue::connect(settings).await.unwrap();

    // The exchange is declared on first publish; an unbound exchange returns the message (mandatory), which the
    // driver reports instead of dropping it silently.
    let error = queue.push_raw(&payload("a"), Some(&name), PublishOptions::default()).await.unwrap_err();
    assert!(error.to_string().contains("unroutable"), "{error}");
    assert!(queue.is_exchange_exists(&exchange).await.unwrap());

    queue.declare_queue(&name, true, false, &Arguments::new()).await.unwrap();
    queue.bind_queue(&name, &exchange, &format!("process.{name}")).await.unwrap();
    queue.push_raw(&payload("b"), Some(&name), PublishOptions::default()).await.unwrap();

    let job = queue.pop(Some(&name)).await.unwrap().expect("routed through the exchange");
    assert_eq!(job.job_id(), Some("b"));
    job.delete().await.unwrap();

    // A delayed message dead-letters through the exchange with the same routing key.
    queue.later_raw(Duration::from_secs(1), &payload("c"), Some(&name), 0).await.unwrap();
    assert!(eventually(10, || async { queue.size(Some(&name)).await.unwrap() == 1 }).await);
    queue.purge(Some(&name)).await.unwrap();
    queue.delete_queue(&name, false, false).await.unwrap();
    queue.delete_exchange(&exchange, false).await.unwrap();
}

// Guarantees ---------------------------------------------------------------------------------------------------

#[tokio::test]
async fn an_unacknowledged_message_is_redelivered_when_the_connection_dies() {
    let mut worker_settings = settings(Transport::Plain);
    let connection_name = worker_settings.connection_name.clone();
    worker_settings.auto_reconnect = true;
    let worker = RabbitMqQueue::connect(worker_settings).await.unwrap();
    let observer = queue(Transport::Plain).await;
    let name = unique("at-least-once");

    worker.push_raw(&payload("a"), Some(&name), PublishOptions::default()).await.unwrap();
    let job = worker.pop(Some(&name)).await.unwrap().expect("a job");
    assert_eq!(job.attempts(), 1);
    assert!(!job.redelivered());

    // The worker dies mid-job: the broker drops its connection, never having seen an ack.
    assert_eq!(Management::new().close_connection(&connection_name).await, 1);

    assert!(
        eventually(10, || async { observer.size(Some(&name)).await.unwrap() == 1 }).await,
        "the broker requeues the unacknowledged message"
    );
    // The dead worker's handle reports the reservation as lost and does not touch the message.
    assert_eq!(job.renew().await.unwrap(), Reservation::Lost);
    assert_eq!(job.delete().await.unwrap(), Reservation::Lost);
    assert_eq!(job.release(Duration::ZERO).await.unwrap(), Reservation::Lost);
    assert_eq!(observer.size(Some(&name)).await.unwrap(), 1, "no duplicate was published");

    let again = observer.pop(Some(&name)).await.unwrap().expect("redelivered");
    assert!(again.redelivered());
    assert_eq!(again.attempts(), 2, "a lapsed reservation counts as an attempt");
    again.delete().await.unwrap();
    observer.delete_queue(&name, false, false).await.unwrap();
}

#[tokio::test]
async fn closing_the_queue_returns_unacknowledged_messages() {
    // Graceful shutdown: PHP rejects the current job with requeue on WorkerStopping (RabbitMQQueue.php:616-627);
    // closing the connection has the same effect.
    let worker = queue(Transport::Plain).await;
    let observer = queue(Transport::Plain).await;
    let name = unique("shutdown");

    worker.push_raw(&payload("a"), Some(&name), PublishOptions::default()).await.unwrap();
    let _job = worker.pop(Some(&name)).await.unwrap().expect("a job");
    assert_eq!(observer.size(Some(&name)).await.unwrap(), 0);

    worker.close().await.unwrap();

    assert!(eventually(5, || async { observer.size(Some(&name)).await.unwrap() == 1 }).await);
    observer.purge(Some(&name)).await.unwrap();
    observer.delete_queue(&name, false, false).await.unwrap();
}

#[tokio::test]
async fn popping_a_missing_queue_does_not_break_the_jobs_a_worker_is_running() {
    // PHP's `basic_get` on a missing queue closes the channel (and so the acks of running jobs); the driver
    // checks on a temporary channel first.
    let queue = queue(Transport::Plain).await;
    let name = unique("in-flight");
    queue.push_raw(&payload("a"), Some(&name), PublishOptions::default()).await.unwrap();
    let job = queue.pop(Some(&name)).await.unwrap().expect("a job");

    assert!(queue.pop(Some(&unique("missing"))).await.unwrap().is_none());

    assert_eq!(job.delete().await.unwrap(), Reservation::Held);
    queue.delete_queue(&name, false, false).await.unwrap();
}

#[tokio::test]
async fn reserve_takes_from_the_first_queue_that_has_a_job() {
    let driver = driver(Transport::Plain).await;
    let (first, second) = (unique("first"), unique("second"));
    driver.push(&second, payload("second"), Duration::ZERO).await.unwrap();
    driver.push(&first, payload("first"), Duration::ZERO).await.unwrap();
    let queues = vec![first.clone(), second.clone(), unique("missing")];

    let job = driver.reserve(&queues).await.unwrap().unwrap();
    assert_eq!((job.job_id(), job.queue()), (Some("first"), first.as_str()));
    job.delete().await.unwrap();
    let job = driver.reserve(&queues).await.unwrap().unwrap();
    assert_eq!((job.job_id(), job.queue()), (Some("second"), second.as_str()));
    job.delete().await.unwrap();
    assert!(driver.reserve(&queues).await.unwrap().is_none());
    for name in [&first, &second] {
        driver.queue().delete_queue(name, false, false).await.unwrap();
    }
}

#[tokio::test]
async fn concurrent_workers_never_receive_the_same_message() {
    let name = unique("concurrent");
    let publisher = queue(Transport::Plain).await;
    let payloads = (0..300).map(|i| payload(&format!("job-{i}"))).collect::<Vec<_>>();
    publisher.bulk_raw(&payloads, Some(&name)).await.unwrap();

    let mut workers = Vec::new();
    for _ in 0..4 {
        let name = name.clone();
        workers.push(tokio::spawn(async move {
            // Each worker has its own connection, like separate worker processes.
            let queue = common::queue(Transport::Plain).await;
            let mut seen = Vec::new();
            while let Some(job) = queue.pop(Some(&name)).await.unwrap() {
                seen.push(job.job_id().unwrap().to_owned());
                assert_eq!(job.delete().await.unwrap(), Reservation::Held);
            }
            seen
        }));
    }
    let mut all = Vec::new();
    for worker in workers {
        all.extend(worker.await.unwrap());
    }
    let unique_ids = all.iter().cloned().collect::<HashSet<_>>();
    assert_eq!(all.len(), 300);
    assert_eq!(unique_ids.len(), 300, "no message was delivered twice");
    publisher.delete_queue(&name, false, false).await.unwrap();
}

#[tokio::test]
async fn delayed_messages_with_different_delays_arrive_in_order_of_their_delays() {
    let queue = queue(Transport::Plain).await;
    let name = unique("delay-order");
    // Pushed longest first: each delay has its own delay queue, so arrival follows the delay, not the push order.
    // `start` is taken before the first push: a delay counts from its own publish, so measuring from after the
    // pushes would shorten the slow message's delay by the time the later pushes took.
    let start = Instant::now();
    for (id, seconds) in [("slow", 4), ("medium", 3), ("fast", 1)] {
        queue.later_raw(Duration::from_secs(seconds), &payload(id), Some(&name), 0).await.unwrap();
    }
    let mut arrived = Vec::new();
    while arrived.len() < 3 && start.elapsed() < Duration::from_secs(12) {
        if let Some(job) = queue.pop(Some(&name)).await.unwrap() {
            arrived.push((job.job_id().unwrap().to_owned(), start.elapsed()));
            job.delete().await.unwrap();
        } else {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    let ids = arrived.iter().map(|(id, _)| id.as_str()).collect::<Vec<_>>();
    assert_eq!(ids, ["fast", "medium", "slow"]);
    assert!(arrived[0].1 >= Duration::from_millis(900), "fast was not early: {:?}", arrived[0].1);
    assert!(arrived[2].1 >= Duration::from_millis(3900), "slow was not late: {:?}", arrived[2].1);
    queue.delete_queue(&name, false, false).await.unwrap();
}

#[tokio::test]
async fn unicode_and_large_payloads_round_trip_unchanged() {
    let driver = driver(Transport::Plain).await;
    let name = unique("payloads");
    let unicode = json!({"id": "u", "text": "Xin chào – 日本語 – emoji 🚀 – \u{0}nul"}).to_string();
    let large = json!({"id": "l", "blob": "x".repeat(3 * 1024 * 1024)}).to_string();

    driver.push(&name, unicode.clone(), Duration::ZERO).await.unwrap();
    driver.push(&name, large.clone(), Duration::ZERO).await.unwrap();

    let first = driver.reserve(&names(&name)).await.unwrap().unwrap();
    assert_eq!(first.payload(), unicode);
    first.delete().await.unwrap();
    let second = driver.reserve(&names(&name)).await.unwrap().unwrap();
    assert_eq!(second.payload().len(), large.len());
    assert_eq!(second.payload(), large);
    second.delete().await.unwrap();
    driver.queue().delete_queue(&name, false, false).await.unwrap();
}

#[tokio::test]
async fn clear_returns_the_count_and_sizes_count_ready_messages() {
    let driver = driver(Transport::Plain).await;
    let name = unique("clear");
    driver.bulk(&name, (0..7).map(|i| payload(&format!("j{i}"))).collect()).await.unwrap();

    let sizes = driver.sizes(&name).await.unwrap().expect("sizes are reported");
    assert_eq!((sizes.pending, sizes.delayed, sizes.reserved, sizes.total()), (7, 0, 0, 7));
    assert!(!sizes.approximate);

    assert_eq!(driver.clear(&name).await.unwrap(), 7);
    assert_eq!(driver.sizes(&name).await.unwrap().unwrap().total(), 0);
    assert_eq!(driver.clear(&unique("missing")).await.unwrap(), 0);
    driver.queue().delete_queue(&name, false, false).await.unwrap();
}

// Recovery -----------------------------------------------------------------------------------------------------

#[tokio::test]
async fn publishing_recovers_after_the_broker_closes_the_connection() {
    let settings = settings(Transport::Plain);
    let connection_name = settings.connection_name.clone();
    let queue = RabbitMqQueue::connect(settings).await.unwrap();
    let management = Management::new();
    let name = unique("recover");

    queue.push_raw(&payload("a"), Some(&name), PublishOptions::default()).await.unwrap();
    for round in 0..3 {
        assert_eq!(management.close_connection(&connection_name).await, 1, "round {round}");
        // The very next push reconnects and succeeds.
        queue.push_raw(&payload("b"), Some(&name), PublishOptions::default()).await.unwrap();
        queue.later_raw(Duration::from_secs(1), &payload("c"), Some(&name), 0).await.unwrap();
        assert!(queue.pop(Some(&unique("missing"))).await.unwrap().is_none());
    }
    queue.purge(Some(&name)).await.unwrap();
    queue.delete_queue(&name, false, false).await.unwrap();
}

#[tokio::test]
async fn every_confirmed_push_survives_connections_dropped_under_load() {
    let settings = settings(Transport::Plain);
    let connection_name = settings.connection_name.clone();
    let queue = RabbitMqQueue::connect(settings).await.unwrap();
    let observer = common::queue(Transport::Plain).await;
    let name = unique("load");
    queue.push_raw(&payload("warm"), Some(&name), PublishOptions::default()).await.unwrap();

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let killer = {
        let stop = Arc::clone(&stop);
        tokio::spawn(async move {
            let management = Management::new();
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(400)).await;
                management.close_connection_now(&connection_name).await;
            }
        })
    };
    let mut publishers = Vec::new();
    for worker in 0..4 {
        let (queue, name) = (queue.clone(), name.clone());
        publishers.push(tokio::spawn(async move {
            let mut confirmed = 0_u64;
            for i in 0..60 {
                if queue
                    .push_raw(&payload(&format!("w{worker}-{i}")), Some(&name), PublishOptions::default())
                    .await
                    .is_ok()
                {
                    confirmed += 1;
                }
            }
            confirmed
        }));
    }
    let mut confirmed = 1; // the warm-up
    for publisher in publishers {
        confirmed += publisher.await.unwrap();
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    killer.await.unwrap();

    let stored = observer.size(Some(&name)).await.unwrap();
    assert!(confirmed > 60, "most pushes succeed through reconnects, only {confirmed} did");
    assert!(stored >= confirmed, "a confirmed push must be stored: confirmed {confirmed}, stored {stored}");
    observer.purge(Some(&name)).await.unwrap();
    observer.delete_queue(&name, false, false).await.unwrap();
}

#[tokio::test]
async fn the_next_host_is_tried_when_one_is_down() {
    let mut settings = settings(Transport::Plain);
    let live = settings.hosts[0].clone();
    settings.hosts = vec![
        HostConfig { host: "127.0.0.1".into(), port: 1, ..live.clone() },
        HostConfig { host: "no-such-host.invalid".into(), ..live.clone() },
        live,
    ];
    let queue = RabbitMqQueue::connect(settings).await.unwrap();
    assert!(queue.channel().await.unwrap().status().connected());

    // With only dead hosts, connecting reports the last failure.
    let dead = RabbitMqSettings::default().host(HostConfig { port: 1, ..HostConfig::default() });
    let error = RabbitMqQueue::connect(dead).await.unwrap().channel().await.unwrap_err();
    assert!(error.to_string().contains("connect"), "{error}");
}

#[tokio::test]
async fn redeclaring_a_queue_with_other_arguments_is_refused_by_the_broker() {
    // Re-declaring a queue with other arguments is PRECONDITION_FAILED, which the driver surfaces (and which is why
    // matching PHP's arguments exactly matters).
    let queue = queue(Transport::Plain).await;
    let name = unique("precondition");
    queue.declare_queue(&name, true, false, &Arguments::new()).await.unwrap();
    let other = queue_with_arguments(&name).await;
    assert!(other.is_err());
    queue.delete_queue(&name, false, false).await.unwrap();
}

async fn queue_with_arguments(name: &str) -> laravel::Result<()> {
    let mut settings = settings(Transport::Plain);
    settings.quorum = true;
    let queue = RabbitMqQueue::connect(settings).await?;
    // The queue exists as classic already, so the driver finds it and doesn't re-declare; declaring it by hand
    // with the quorum arguments is what the broker refuses.
    queue.declare_queue(name, true, false, &queue.settings().queue_arguments(name)).await
}

#[test]
fn exchange_kinds_map_like_php() {
    let settings = RabbitMqSettings::default();
    for (name, kind) in [
        ("direct", ExchangeKind::Direct),
        ("topic", ExchangeKind::Topic),
        ("fanout", ExchangeKind::Fanout),
        ("TOPIC", ExchangeKind::Topic),
    ] {
        assert_eq!(settings.resolve_exchange_type(Some(name)), kind);
    }
}
