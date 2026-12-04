//! Port of upstream `tests/Feature/TestCase.php` (v15.0.2), which `QueueTest` runs over a plain connection and
//! `SslQueueTest` (skipped upstream) over TLS, plus `QueueTest::testConnection` and `::testWithoutReconnect`.
//! The `plain` and `ssl` modules run the same scenarios over both transports.
#![allow(missing_docs)]

mod common;

use std::time::Duration;

use common::{Transport, driver, eventually, pause, payload, queue, settings, unique};
use laravel::queue::{Driver, Failed, Reservation, ReservedJob};
use laravel_queue_rabbitmq::{PublishOptions, RabbitMqQueue};

async fn size(queue: &RabbitMqQueue, name: &str) -> u64 {
    queue.size(Some(name)).await.unwrap()
}

macro_rules! suite {
    ($module:ident, $transport:expr) => {
        mod $module {
            use super::*;

            const T: Transport = $transport;

            // Feature\TestCase::testSizeDoesNotThrowExceptionOnUnknownQueue
            #[tokio::test]
            async fn size_does_not_throw_on_unknown_queue() {
                let queue = queue(T).await;
                assert_eq!(size(&queue, &unique("unknown")).await, 0);
            }

            // Feature\TestCase::testPopNothing
            #[tokio::test]
            async fn pop_nothing() {
                let queue = queue(T).await;
                assert!(queue.pop(Some(&unique("foo"))).await.unwrap().is_none());
            }

            // Feature\TestCase::testPushRaw
            #[tokio::test]
            async fn push_raw() {
                let queue = queue(T).await;
                let name = unique("push-raw");
                let body = unique("random-payload");
                queue.push_raw(&body, Some(&name), PublishOptions::default()).await.unwrap();

                pause(1).await;

                assert_eq!(size(&queue, &name).await, 1);
                let job = queue.pop(Some(&name)).await.unwrap().expect("a job");
                assert_eq!(job.attempts(), 1);
                assert_eq!(job.payload(), body);
                assert!(job.job_id().is_none());

                assert_eq!(job.delete().await.unwrap(), Reservation::Held);
                assert_eq!(size(&queue, &name).await, 0);
                queue.delete_queue(&name, false, false).await.unwrap();
            }

            // Feature\TestCase::testPush
            #[tokio::test]
            async fn push() {
                let driver = driver(T).await;
                let name = unique("push");
                let id = unique("id");
                driver.push(&name, payload(&id), Duration::ZERO).await.unwrap();

                pause(1).await;

                assert_eq!(size(driver.queue(), &name).await, 1);
                let job = driver.reserve(std::slice::from_ref(&name)).await.unwrap().expect("a job");
                assert_eq!(job.attempts(), 1);
                assert_eq!(job.queue(), name);
                assert_eq!(job.job_id(), Some(id.as_str()));
                let body: serde_json::Value = serde_json::from_str(job.payload()).unwrap();
                assert_eq!(body["id"], id.as_str());
                assert_eq!(body["job"], "tests.job");

                job.delete().await.unwrap();
                assert_eq!(size(driver.queue(), &name).await, 0);
                driver.queue().delete_queue(&name, false, false).await.unwrap();
            }

            // Feature\TestCase::testLaterRaw
            #[tokio::test]
            async fn later_raw() {
                let queue = queue(T).await;
                let name = unique("later-raw");
                let body = unique("random-payload");
                queue.later_raw(Duration::from_secs(3), &body, Some(&name), 0).await.unwrap();

                pause(1).await;

                assert_eq!(size(&queue, &name).await, 0);
                assert!(queue.pop(Some(&name)).await.unwrap().is_none());

                pause(3).await;

                assert_eq!(size(&queue, &name).await, 1);
                let job = queue.pop(Some(&name)).await.unwrap().expect("a job");
                assert_eq!(job.payload(), body);

                job.delete().await.unwrap();
                assert_eq!(size(&queue, &name).await, 0);
                queue.delete_queue(&name, false, false).await.unwrap();
            }

            // Feature\TestCase::testLater
            #[tokio::test]
            async fn later() {
                let driver = driver(T).await;
                let name = unique("later");
                let id = unique("id");
                driver.push(&name, payload(&id), Duration::from_secs(3)).await.unwrap();

                pause(1).await;

                assert_eq!(size(driver.queue(), &name).await, 0);
                assert!(driver.reserve(std::slice::from_ref(&name)).await.unwrap().is_none());

                pause(3).await;

                assert_eq!(size(driver.queue(), &name).await, 1);
                let job = driver.reserve(std::slice::from_ref(&name)).await.unwrap().expect("a job");
                assert_eq!(job.job_id(), Some(id.as_str()));
                let body: serde_json::Value = serde_json::from_str(job.payload()).unwrap();
                assert_eq!(body["job"], "tests.job");

                job.delete().await.unwrap();
                assert_eq!(size(driver.queue(), &name).await, 0);
                driver.queue().delete_queue(&name, false, false).await.unwrap();
            }

            // Feature\TestCase::testBulk
            #[tokio::test]
            async fn bulk() {
                let driver = driver(T).await;
                let name = unique("bulk");
                let count = 100;
                let payloads = (0..count).map(|i| payload(&format!("job-{i}"))).collect::<Vec<_>>();
                driver.bulk(&name, payloads).await.unwrap();

                pause(1).await;

                assert_eq!(size(driver.queue(), &name).await, count);
                // Published in order.
                let first = driver.reserve(std::slice::from_ref(&name)).await.unwrap().unwrap();
                assert_eq!(first.job_id(), Some("job-0"));
                driver.queue().purge(Some(&name)).await.unwrap();
                driver.queue().delete_queue(&name, false, false).await.unwrap();
            }

            // Feature\TestCase::testReleaseRaw
            #[tokio::test]
            async fn release_raw() {
                let queue = queue(T).await;
                let name = unique("release-raw");
                queue.push_raw(&unique("random-payload"), Some(&name), PublishOptions::default()).await.unwrap();

                pause(1).await;

                assert_eq!(size(&queue, &name).await, 1);
                let mut job = queue.pop(Some(&name)).await.unwrap().expect("a job");
                assert_eq!(job.attempts(), 1);

                for attempt in 2..=4 {
                    job.release(Duration::ZERO).await.unwrap();

                    pause(1).await;

                    assert_eq!(size(&queue, &name).await, 1);
                    job = queue.pop(Some(&name)).await.unwrap().expect("a job");
                    assert_eq!(job.attempts(), attempt);
                }

                job.delete().await.unwrap();
                assert_eq!(size(&queue, &name).await, 0);
                queue.delete_queue(&name, false, false).await.unwrap();
            }

            // Feature\TestCase::testRelease
            #[tokio::test]
            async fn release() {
                let driver = driver(T).await;
                let name = unique("release");
                driver.push(&name, payload(&unique("id")), Duration::ZERO).await.unwrap();

                pause(1).await;

                assert_eq!(size(driver.queue(), &name).await, 1);
                let mut job = driver.reserve(std::slice::from_ref(&name)).await.unwrap().expect("a job");
                assert_eq!(job.attempts(), 1);
                let id = job.job_id().map(str::to_owned);

                for attempt in 2..=4 {
                    job.release(Duration::ZERO).await.unwrap();

                    pause(1).await;

                    assert_eq!(size(driver.queue(), &name).await, 1);
                    job = driver.reserve(std::slice::from_ref(&name)).await.unwrap().expect("a job");
                    assert_eq!(job.attempts(), attempt);
                    // The released message keeps its identity.
                    assert_eq!(job.job_id().map(str::to_owned), id);
                }

                job.delete().await.unwrap();
                assert_eq!(size(driver.queue(), &name).await, 0);
                driver.queue().delete_queue(&name, false, false).await.unwrap();
            }

            // Feature\TestCase::testReleaseWithDelayRaw
            #[tokio::test]
            async fn release_with_delay_raw() {
                let queue = queue(T).await;
                let name = unique("release-delay-raw");
                queue.push_raw(&unique("random-payload"), Some(&name), PublishOptions::default()).await.unwrap();

                pause(1).await;

                assert_eq!(size(&queue, &name).await, 1);
                let mut job = queue.pop(Some(&name)).await.unwrap().expect("a job");
                assert_eq!(job.attempts(), 1);

                for attempt in 2..=4 {
                    job.release(Duration::from_secs(4)).await.unwrap();

                    pause(1).await;

                    assert_eq!(size(&queue, &name).await, 0);
                    assert!(queue.pop(Some(&name)).await.unwrap().is_none());

                    pause(4).await;

                    assert_eq!(size(&queue, &name).await, 1);
                    job = queue.pop(Some(&name)).await.unwrap().expect("a job");
                    assert_eq!(job.attempts(), attempt);
                }

                job.delete().await.unwrap();
                assert_eq!(size(&queue, &name).await, 0);
                queue.delete_queue(&name, false, false).await.unwrap();
            }

            // Feature\TestCase::testReleaseInThePast. PHP releases with a negative delay; a Rust `Duration` can't
            // be negative, so a zero delay stands for "available now".
            #[tokio::test]
            async fn release_in_the_past() {
                let driver = driver(T).await;
                let name = unique("release-past");
                driver.push(&name, payload(&unique("id")), Duration::ZERO).await.unwrap();

                let job = driver.reserve(std::slice::from_ref(&name)).await.unwrap().expect("a job");
                job.release(Duration::ZERO).await.unwrap();

                pause(1).await;

                let job = driver.reserve(std::slice::from_ref(&name)).await.unwrap().expect("a job");
                job.delete().await.unwrap();
                assert_eq!(size(driver.queue(), &name).await, 0);
                driver.queue().delete_queue(&name, false, false).await.unwrap();
            }

            // Feature\TestCase::testReleaseAndReleaseWithDelayAttempts
            #[tokio::test]
            async fn release_and_release_with_delay_attempts() {
                let driver = driver(T).await;
                let name = unique("release-mixed");
                driver.push(&name, payload(&unique("id")), Duration::ZERO).await.unwrap();

                pause(1).await;

                assert_eq!(size(driver.queue(), &name).await, 1);
                let job = driver.reserve(std::slice::from_ref(&name)).await.unwrap().expect("a job");

                job.release(Duration::ZERO).await.unwrap();

                pause(1).await;

                let job = driver.reserve(std::slice::from_ref(&name)).await.unwrap().expect("a job");
                assert_eq!(job.attempts(), 2);

                job.release(Duration::from_secs(3)).await.unwrap();

                pause(4).await;

                let job = driver.reserve(std::slice::from_ref(&name)).await.unwrap().expect("a job");
                assert_eq!(job.attempts(), 3);

                job.delete().await.unwrap();
                assert_eq!(size(driver.queue(), &name).await, 0);
                driver.queue().delete_queue(&name, false, false).await.unwrap();
            }

            // Feature\TestCase::testDelete
            #[tokio::test]
            async fn delete() {
                let driver = driver(T).await;
                let name = unique("delete");
                driver.push(&name, payload(&unique("id")), Duration::ZERO).await.unwrap();

                let job = driver.reserve(std::slice::from_ref(&name)).await.unwrap().expect("a job");
                job.delete().await.unwrap();

                pause(1).await;

                assert_eq!(size(driver.queue(), &name).await, 0);
                assert!(driver.reserve(std::slice::from_ref(&name)).await.unwrap().is_none());
                driver.queue().delete_queue(&name, false, false).await.unwrap();
            }

            // Feature\TestCase::testFailed. PHP's `hasFailed()` and `isDeleted()` are state of the PHP job object;
            // here the outcome is `Failed::Removed` and the message is gone.
            #[tokio::test]
            async fn failed() {
                let driver = driver(T).await;
                let name = unique("failed");
                driver.push(&name, payload(&unique("id")), Duration::ZERO).await.unwrap();

                let job = driver.reserve(std::slice::from_ref(&name)).await.unwrap().expect("a job");
                let outcome = job.fail(&laravel::abort_with(500, "tests.job has an exception.")).await.unwrap();

                pause(1).await;

                assert_eq!(outcome, Failed::Removed);
                assert_eq!(size(driver.queue(), &name).await, 0);
                assert!(driver.reserve(std::slice::from_ref(&name)).await.unwrap().is_none());
                driver.queue().delete_queue(&name, false, false).await.unwrap();
            }

            // QueueTest::testConnection (and SslQueueTest::testConnection): PHP checks the class of the channel's
            // connection; here the lazy connection is open after first use and the channel is open.
            #[tokio::test]
            async fn connection() {
                let queue = queue(T).await;
                assert!(!queue.is_connected().await, "lazy: nothing connected yet");
                let channel = queue.channel().await.unwrap();
                assert!(channel.status().connected());
                assert!(queue.is_connected().await);
            }
        }
    };
}

suite!(plain, Transport::Plain);
suite!(ssl, Transport::Ssl);

// QueueTest::testWithoutReconnect: with reconnecting off, a closed connection stays closed and the next push
// fails, as PHP's does with AMQPChannelClosedException.
#[tokio::test]
async fn without_reconnect_a_closed_connection_fails_the_next_push() {
    let mut settings = settings(Transport::Plain);
    settings.auto_reconnect = false;
    let queue = RabbitMqQueue::connect(settings).await.unwrap();
    let name = unique("without-reconnect");

    queue.push_raw(&payload("a"), Some(&name), PublishOptions::default()).await.unwrap();
    pause(1).await;
    assert_eq!(size(&queue, &name).await, 1);

    queue.close().await.unwrap();
    assert!(!queue.is_connected().await);

    let error = queue.push_raw(&payload("b"), Some(&name), PublishOptions::default()).await.unwrap_err();
    assert!(error.to_string().contains("auto_reconnect"), "{error}");

    let _ = eventually(1, || async { true }).await;
}

// Not in PHP: the default is to reconnect, so the same sequence succeeds. (The PHP package leaves recovery to the
// worker restarting.)
#[tokio::test]
async fn with_reconnect_a_closed_connection_is_reopened_by_the_next_push() {
    let queue = queue(Transport::Plain).await;
    let name = unique("with-reconnect");

    queue.push_raw(&payload("a"), Some(&name), PublishOptions::default()).await.unwrap();
    queue.close().await.unwrap();
    assert!(!queue.is_connected().await);

    queue.push_raw(&payload("b"), Some(&name), PublishOptions::default()).await.unwrap();
    assert!(queue.is_connected().await);
    assert_eq!(size(&queue, &name).await, 2);
    queue.purge(Some(&name)).await.unwrap();
    queue.delete_queue(&name, false, false).await.unwrap();
}
