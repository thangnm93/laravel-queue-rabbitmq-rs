//! The driver inside a real Laravel for Rust application: provider registration, dispatching, `queue:work`,
//! delays, releases, retries, failed hooks, chains and `sizes`, against the real broker.
#![allow(missing_docs)]

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{Transport, eventually, unique};
use laravel::config::Env;
use laravel::config::queue::FailedJobs;
use laravel::container::Inject;
use laravel::queue::{Attempt, Queueable, job};
use laravel::testing::{MakesConsoleRequests, TestCommandResult};
use laravel::time::ToSpan;
use laravel::{Application, queue};
use laravel_queue_rabbitmq::{RabbitMqQueue, RabbitMqQueueServiceProvider};

#[derive(Clone, Default)]
struct Records(Arc<Mutex<Vec<String>>>);

impl Records {
    fn push(&self, line: String) {
        self.0.lock().unwrap().push(line);
    }

    fn all(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

#[derive(Queueable)]
struct Flaky {
    id: u32,
    failures: u32,
}

#[job(name = "rabbitmq.flaky", tries = 2, backoff = 1.seconds())]
impl Flaky {
    async fn handle(self, records: Inject<Records>, attempt: &Attempt) -> laravel::Result<()> {
        records.push(format!("flaky {} attempt {}", self.id, attempt.number()));
        if attempt.number() <= self.failures {
            return Err(laravel::abort_with(500, format!("flaky {} broke", self.id)));
        }
        Ok(())
    }

    async fn failed(self, error: &laravel::Error, records: Inject<Records>) {
        records.push(format!("failed hook {}: {error}", self.id));
    }
}

#[derive(Queueable)]
struct SelfReleasing;

#[job(name = "rabbitmq.self_releasing", tries = 3)]
impl SelfReleasing {
    async fn handle(self, records: Inject<Records>, attempt: &Attempt) {
        records.push(format!("self-releasing attempt {} on {}", attempt.number(), attempt.queue()));
        if attempt.number() == 1 {
            attempt.release(1.seconds());
        }
    }
}

#[derive(Queueable)]
struct Step(String);

#[job(name = "rabbitmq.step")]
impl Step {
    async fn handle(self, records: Inject<Records>) {
        records.push(format!("step {}", self.0));
    }
}

fn app(queue_name: &str, records: Records) -> Application {
    let settings = common::settings(Transport::Plain).queue(queue_name);
    Application::configure()
        .replace_env(Env::default())
        // One line registers the driver and a `rabbitmq` connection from the environment...
        .with_providers(|providers| {
            providers.add(RabbitMqQueueServiceProvider);
        })
        // ...which the application then points at its own queue.
        .with_config(move |config, _| {
            config.queue.default = "rabbitmq".into();
            config.queue.failed = FailedJobs::Discard;
            config.queue.add_connection("rabbitmq", laravel_queue_rabbitmq::connection(settings));
        })
        .with_services(move |services| {
            services.instance(records);
        })
        .create()
}

async fn work(app: &Application) -> TestCommandResult {
    tokio::time::timeout(Duration::from_secs(60), app.command("queue:work --stop-when-empty --sleep 1"))
        .await
        .expect("the worker should stop once no job is available")
}

/// Run the worker until `done` holds: `--stop-when-empty` exits while released and delayed jobs still wait in
/// their delay queues.
async fn work_until(app: &Application, records: &Records, done: impl Fn(&[String]) -> bool) {
    let finished = eventually(40, || async {
        work(app).await.assert_successful();
        done(&records.all())
    })
    .await;
    assert!(finished, "the worker never reached the expected state: {:#?}", records.all());
}

async fn cleanup(queue_name: &str) {
    let queue = RabbitMqQueue::connect(common::settings(Transport::Plain)).await.unwrap();
    queue.purge(Some(queue_name)).await.unwrap();
    queue.delete_queue(queue_name, false, false).await.unwrap();
}

#[tokio::test]
async fn the_worker_runs_retries_releases_and_fails_jobs_through_rabbitmq() {
    let (name, records) = (unique("worker"), Records::default());
    let app = app(&name, records.clone());

    app.scope(async || {
        SelfReleasing.dispatch().await?;
        Flaky { id: 1, failures: 1 }.dispatch().await?;
        Flaky { id: 2, failures: 5 }.dispatch().await
    })
    .await
    .unwrap();

    let first = work(&app).await;
    first.assert_successful().assert_error_output_contains("rabbitmq");

    work_until(&app, &records, |lines| lines.iter().any(|line| line.starts_with("failed hook 2"))).await;

    let lines = records.all();
    for expected in [
        format!("self-releasing attempt 1 on {name}"),
        format!("self-releasing attempt 2 on {name}"),
        "flaky 1 attempt 1".into(),
        "flaky 1 attempt 2".into(),
        "flaky 2 attempt 1".into(),
        "flaky 2 attempt 2".into(),
        "failed hook 2: flaky 2 broke".into(),
    ] {
        assert!(lines.contains(&expected), "missing `{expected}` in {lines:#?}");
    }
    assert_eq!(lines.iter().filter(|line| line.starts_with("flaky 1")).count(), 2);
    assert_eq!(lines.iter().filter(|line| line.starts_with("flaky 2")).count(), 2, "tries = 2");
    cleanup(&name).await;
}

#[tokio::test]
async fn a_delayed_dispatch_runs_only_after_its_delay() {
    let (name, records) = (unique("delayed"), Records::default());
    let app = app(&name, records.clone());

    app.scope(async || {
        Step("delayed".into()).dispatch().delay(3.seconds()).await?;
        Step("now".into()).dispatch().await
    })
    .await
    .unwrap();

    work(&app).await.assert_successful();
    assert_eq!(records.all(), ["step now"], "the delayed job isn't available yet");

    work_until(&app, &records, |lines| lines.len() == 2).await;
    assert_eq!(records.all(), ["step now", "step delayed"]);
    cleanup(&name).await;
}

#[tokio::test]
async fn a_chain_runs_its_jobs_in_order() {
    let (name, records) = (unique("chain"), Records::default());
    let app = app(&name, records.clone());

    app.scope(async || queue::chain((Step("one".into()), Step("two".into()), Step("three".into()))).await)
        .await
        .unwrap();

    work_until(&app, &records, |lines| lines.len() == 3).await;
    assert_eq!(records.all(), ["step one", "step two", "step three"]);
    cleanup(&name).await;
}

#[tokio::test]
async fn the_queue_manager_reports_sizes_for_the_connection() {
    let (name, records) = (unique("sizes"), Records::default());
    let app = app(&name, records.clone());

    let sizes = app
        .scope(async || {
            for _ in 0..3 {
                Step("counted".into()).dispatch().await?;
            }
            queue::manager().sizes("rabbitmq", &name).await
        })
        .await
        .unwrap()
        .expect("RabbitMQ reports sizes");

    assert_eq!((sizes.pending, sizes.delayed, sizes.reserved), (3, 0, 0));
    work(&app).await.assert_successful();
    assert_eq!(records.all().len(), 3);
    cleanup(&name).await;
}

#[tokio::test]
async fn a_job_dispatched_in_a_transaction_reaches_the_broker_only_after_the_commit() {
    // The framework dispatches after the transaction commits (`queue::after_commit`), whatever the driver. The
    // PHP package covers the same behaviour in `testPushAfterCommit` with its `afterCommit` option.
    let (name, records) = (unique("after-commit"), Records::default());
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("app.sqlite");
    std::fs::File::create(&database).unwrap();
    let settings = common::settings(Transport::Plain).queue(&name);
    let app = Application::configure()
        .for_testing(directory.path())
        .with_env("DB_CONNECTION", "sqlite")
        .with_env("DATABASE_URL", format!("sqlite://{}?mode=rwc", database.display()))
        .with_providers(|providers| {
            providers.add(RabbitMqQueueServiceProvider);
        })
        .with_config(move |config, _| {
            config.queue.default = "rabbitmq".into();
            config.queue.failed = FailedJobs::Discard;
            config.queue.add_connection("rabbitmq", laravel_queue_rabbitmq::connection(settings));
        })
        .with_services({
            let records = records.clone();
            move |services| {
                services.instance(records);
            }
        })
        .create();
    let queue = RabbitMqQueue::connect(common::settings(Transport::Plain)).await.unwrap();

    app.scope(async || {
        laravel::db::transaction(async |_tx| {
            Step("committed".into()).dispatch().await?;
            assert_eq!(queue.size(Some(&name)).await?, 0, "not published before the commit");
            Ok::<_, laravel::Error>(())
        })
        .await?;
        Ok::<_, laravel::Error>(())
    })
    .await
    .unwrap();

    assert_eq!(queue.size(Some(&name)).await.unwrap(), 1, "published once the transaction committed");
    cleanup(&name).await;
}
