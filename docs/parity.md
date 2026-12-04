# Parity with the PHP package

Every test method of `vladimir-yuldashev/laravel-queue-rabbitmq` v15.0.2 is ported, adapted to the Laravel for Rust
contract, or marked not applicable with a reason. Assertions are never weakened to make a test pass.

## Test matrix (upstream tests at tag v15.0.2)

42 test methods in `tests/Feature/{ConnectorTest,QueueTest,SslQueueTest,TestCase}.php` and
`tests/Functional/{RabbitMQQueueTest,TestCase}.php`. The two Feature classes inherit `Feature\TestCase`, so
`QueueTest` runs its 19 methods plus 2 of its own and `SslQueueTest` (skipped upstream: `markTestSkipped` in
`setUp`) runs the 19 plus 1: 61 executions in total. Rust runs the inherited methods over both transports with the
`plain` and `ssl` modules of `tests/parity_feature.rs` (TLS broker in `docker-compose.test.yml`).

Status: **ported** = same scenario and assertions; **adapted** = same intent, changed for a contract difference
(reason given); **N/A** = PHP-only concept (reason given).

| # | PHP test | Rust test | Status / reason |
| - | --- | --- | --- |
| 1 | `Feature\TestCase::testSizeDoesNotThrowExceptionOnUnknownQueue` | `parity_feature::{plain,ssl}::size_does_not_throw_on_unknown_queue` | ported |
| 2 | `::testPopNothing` | `::pop_nothing` | ported |
| 3 | `::testPushRaw` | `::push_raw` | ported |
| 4 | `::testPush` | `::push` | adapted: PHP pushes a serialized `TestJob` and asserts Laravel's payload keys (`displayName`, `maxTries`, ...); Rust pushes a Laravel for Rust JSON payload through `Driver::push` and asserts `id`, job id, attempts, queue, body |
| 5 | `::testPushAfterCommit` | `laravel_worker::a_job_dispatched_in_a_transaction_reaches_the_broker_only_after_the_commit` | adapted: the framework (not the driver) defers dispatch to the DB commit, so the test dispatches through the framework in a SQLite transaction (plain transport only; not transport dependent) |
| 6 | `::testLaterRaw` | `::later_raw` | ported |
| 7 | `::testLater` | `::later` | adapted: same as #4 |
| 8 | `::testBulk` | `::bulk` | ported (also asserts publish order) |
| 9 | `::testPushEncrypted` | - | N/A: `ShouldBeEncrypted` is a PHP job interface; Laravel for Rust has no payload encryption in the queue, and the driver never inspects payloads |
| 10 | `::testPushEncryptedAfterCommit` | - | N/A: same as #9 |
| 11 | `::testEncryptedLater` | - | N/A: same as #9 |
| 12 | `::testEncryptedBulk` | - | N/A: same as #9 |
| 13 | `::testReleaseRaw` | `::release_raw` | ported |
| 14 | `::testRelease` | `::release` | ported (also asserts the job id survives a release) |
| 15 | `::testReleaseWithDelayRaw` | `::release_with_delay_raw` | ported |
| 16 | `::testReleaseInThePast` | `::release_in_the_past` | adapted: PHP releases with `-3`; a Rust `Duration` can't be negative, so `Duration::ZERO` |
| 17 | `::testReleaseAndReleaseWithDelayAttempts` | `::release_and_release_with_delay_attempts` | ported |
| 18 | `::testDelete` | `::delete` | ported |
| 19 | `::testFailed` | `::failed` | adapted: `hasFailed()`/`isDeleted()` are PHP job-object state; Rust asserts `Failed::Removed` and an empty queue |
| 20 | `QueueTest::testConnection` | `::connection` | adapted: no connection class to assert; asserts lazy-then-connected and an open channel |
| 21 | `QueueTest::testWithoutReconnect` | `parity_feature::without_reconnect_a_closed_connection_fails_the_next_push` | adapted: Rust reconnects by default (D4), so the PHP behaviour is the `auto_reconnect = false` setting; the default is tested by `with_reconnect_a_closed_connection_is_reopened_by_the_next_push` |
| 22 | `SslQueueTest::testConnection` | `parity_feature::ssl::connection` | adapted: as #20, over TLS |
| 23 | `ConnectorTest::testLazyConnection` | `parity_connector::lazy_connection` | adapted: class assertions (`AMQPLazyConnection`) dropped; not-connected then connected asserted |
| 24 | `ConnectorTest::testLazyStreamConnection` | `parity_connector::lazy_stream_connection` | adapted: the "default" connection type is the `lazy` setting; both values tested |
| 25 | `ConnectorTest::testSslConnection` (skipped upstream) | `parity_connector::ssl_connection` | adapted: runs for real against a TLS broker with `verify_peer` and a CA file |
| 26 | `ConnectorTest::testNoVerificationSslConnection` | `parity_connector::no_verification_ssl_connection` | adapted: PHP checks the flag reached its config object; Rust connects to a broker whose certificate an unrelated CA signed: refused with verification, accepted without. Plus `ssl_connection_with_a_client_certificate` |
| 27 | `RabbitMQQueueTest::testConnection` | `parity_functional::connection` | adapted: connections built from env-style lookups instead of config arrays |
| 28 | `::testConfigRerouteFailed` | `::config_reroute_failed` | adapted: settings fields instead of reflection on `rabbitMQConfig` (same for 29-36); `options`/`empty`/`null` connections are `from_lookup` with values / `""` / unset |
| 29 | `::testConfigPrioritizeDelayed` | `::config_prioritize_delayed` | adapted |
| 30 | `::testQueueMaxPriority` | `::queue_max_priority` | adapted (plus the "only > 1" rule) |
| 31 | `::testConfigExchangeType` | `::config_exchange_type` | adapted |
| 32 | `::testExchange` | `::exchange` | adapted |
| 33 | `::testFailedExchange` | `::failed_exchange` | adapted |
| 34 | `::testRoutingKey` | `::routing_key` | adapted |
| 35 | `::testFailedRoutingKey` | `::failed_routing_key` | adapted |
| 36 | `::testConfigQuorum` | `::config_quorum` | adapted |
| 37 | `::testDeclareDeleteExchange` | `::declare_delete_exchange` | ported |
| 38 | `::testDeclareDeleteQueue` | `::declare_delete_queue` | ported |
| 39 | `::testQueueArguments` | `::queue_arguments` | ported (keys and values, in order, with AMQP types) |
| 40 | `::testDelayQueueArguments` | `::delay_queue_arguments` | ported |
| 41 | `Functional\TestCase::testConnectChannel` | `::connect_channel` | adapted: channel identity by id instead of object identity |
| 42 | `Functional\TestCase::testReconnect` | `::reconnect` | adapted: same steps, no reflection |

Counts: **42 methods = 14 ported + 24 adapted + 4 N/A** (61 PHP executions; the 19 inherited methods run twice).

## Design decisions

- **D1 lapin on tokio.** `lapin` 3.7 with `tokio-executor-trait` / `tokio-reactor-trait` (the framework is tokio) and
  rustls with the ring provider (the framework's sqs driver uses ring too). TLS goes through lapin's
  `Connection::connector` so `verify_peer = false` can use a custom verifier; lapin's own TLS config can't skip
  verification. Rejected: `deadpool-lapin` (adds a pool nothing needs; the driver owns one connection and three
  kinds of channel).
- **D2 payloads are opaque.** The driver publishes the framework's JSON payload unchanged. Rejected: a PHP-compatible
  envelope (would need a PHP-side class to run Rust jobs; out of scope, see README for `laravel-rust-bridge`).
- **D3 `reserve` is `basic_get`, not a consumer.** PHP's `queue:work` path is `basic_get` per call; `reserve` must
  return one job from the first non-empty queue in order, and `basic_get` gives that with no prefetched messages
  stranded in a worker and no consumer state. Cost: one round trip per poll and per queue, and no push latency:
  the worker's `--sleep` is the latency. Rejected for now: a prefetch consumer (lower latency, but jobs sit unacked
  inside a worker that may be slow or stopped; ordering across queues needs a consumer per queue). Reopen if poll
  load on the broker matters.
- **D4 reconnect and retry once.** A dropped connection is reopened on the next call (`auto_reconnect`, default
  on), and a call that failed because the connection or channel was dead is retried once after reopening. PHP only restarts the worker. `auto_reconnect = false` gives PHP's behaviour.
- **D5 a redelivered message counts one more attempt.** PHP counts only the header, so a worker that crashes
  mid-job redelivers forever with the same attempts (a poison loop). The framework
  contract says lapsed reservations count, so `attempts = header + 1 + redelivered`. A release writes the
  attempts it saw, so the count stays consistent with what PHP reads (`php_interop` proves PHP reads our header).
- **D6 publisher confirms.** Pushes use a confirm channel and the `mandatory` flag (as PHP sets it, but PHP never
  waits for the answer): `push` returns only after the broker accepted the message, and an unroutable message
  (exchange without binding) is an error rather than a silent drop. A bulk publishes everything then awaits all
  confirms once.
- **D7 `fail` still returns `Removed`.** PHP rejects (dead-lettering when configured) and the Laravel PHP worker
  also records the job in `failed_jobs`; `Failed::Kept` would stop the framework doing that.
- **D8 `renew`.** AMQP has no lease: `Held` while the channel is open, `Lost` when it closed (the broker already
  requeued the message). Operational note: RabbitMQ's `consumer_timeout` (30 min by default; CloudAMQP uses 4 h)
  applies to unacknowledged deliveries, so jobs longer than that lose their channel.
- **D9 missing queue on `pop`.** PHP lets `basic_get` hit a 404 and recreates the channel, which kills the acks of
  jobs running on the same channel. The driver passive-checks on a temporary channel first (cached once true).
- **D10 `size` is `pending` only.** Like PHP (`delayedSize`, `reservedSize` return 0). Counting delay queues would
  need the management API. Rejected: scanning delay queues by name (not discoverable over AMQP).
- **D11 exchange declare waits for the answer.** PHP uses `nowait`; waiting surfaces conflicts and makes the
  exchange visible to the next call.
- **D12 delays round up to whole seconds** (`secondsUntil` * 1000), so `.delay.<ms>` names match PHP's.
- **D13 interop is phased.** PHP runs in its own container; `scripts/php-interop.sh` alternates PHP steps and the
  `#[ignore]`d phases of `tests/php_interop.rs` (the Spatie pattern needs `php` in the same process, which the
  `rust:1.99` image doesn't have). PHP fixture versions are exact (`tests/php/composer.json`, lockfile committed).
- **D14 test certificates are generated** (`tests/rabbitmq/gen-certs.sh`) instead of using upstream's
  `tests/files/*` (checked: expiry unknown, and they are for upstream's compose host names).
- **D15 no per-job message priority, no encrypted jobs.** PHP's `createMessage` unserializes the job (decrypting it
  first when it is `ShouldBeEncrypted`) to copy a public `$priority` property into the AMQP `priority`. Laravel for
  Rust 0.2.0 jobs have no priority and `laravel-rust-queue` has no encrypted-job concept (the framework has `crypt`,
  but the queue never uses it), and payloads are opaque (D2), so there is nothing to read or decrypt. Encryption in
  PHP is done by Laravel core (`Illuminate\Queue\Queue::createPayload`), not the driver, so it belongs upstream in
  `laravel-rust-queue`; the driver would need no change. Not ported, and no upstream test covers priority. Reopen
  if the framework adds either.
- **D16 connection defaults are php-amqplib's.** The PHP package's own config sets no connection options, so
  `heartbeat` is 0 (disabled) and `read_write_timeout` and `connection_timeout` are 3 s, as in php-amqplib's
  `AMQPConnectionConfig`. In the driver `read_write_timeout` bounds each broker round trip.

## Additions beyond parity

Each is justified by what Laravel for Rust's built-in drivers offer (a) or by production safety (b).

| Addition | Why | Test |
| --- | --- | --- |
| `Driver::bulk` with one confirm wait | (a) redis/sqs override `bulk` | `parity_feature::bulk`, `broker_behaviour::concurrent_workers...` |
| `Driver::sizes` (pending) | (a) redis/sqs report `QueueSizes` | `broker_behaviour::clear_returns_the_count_and_sizes...`, `laravel_worker::the_queue_manager_reports_sizes...` |
| Publisher confirms + mandatory errors | (b) `push` must not report success for a message the broker lost | `broker_behaviour::a_configured_exchange_routes...`, `every_confirmed_push_survives...` |
| At-least-once: unacked message returns when the connection dies; stale handles report `Lost` and publish nothing | (b) and the contract's `Reservation::Lost` | `an_unacknowledged_message_is_redelivered...`, `closing_the_queue_returns_unacknowledged_messages` |
| Redelivery counts as an attempt | (a) contract; (b) ends poison loops | same test (`attempts == 2`) |
| Missing queue does not break running jobs | (b) D9 | `popping_a_missing_queue_does_not_break...` |
| Reconnect + retry once, under load | (b) | `publishing_recovers_after_the_broker_closes_the_connection`, `every_confirmed_push_survives_connections_dropped_under_load` |
| `connection_name` (client property, `RABBITMQ_CONNECTION_NAME`) | (b) operators find the worker in the management UI; the tests also use it to close one connection | used by the recovery tests |
| Multi-host failover on the lazy connection | the brief; PHP's lazy class refuses it | `the_next_host_is_tried_when_one_is_down` |
| `reserve` order across queues; concurrent workers; delay ordering; unicode and 3 MiB payloads; quorum queues; failed rerouting; exchange routing | (a) worker queue-priority semantics, (b) correctness | `broker_behaviour` |
| Framework end-to-end: provider, `queue:work`, retry/backoff, release, failed hook, delay, chain | (a) | `laravel_worker` |
| PHP interop with the real package | the brief | `php_interop` + `scripts/php-interop.sh` |

Not added (no one needs them yet): consumer/prefetch mode (D3), batches over RabbitMQ (framework-level, payload
only; chains are tested), delayed/reserved sizes (D10), Horizon, a connection pool.
