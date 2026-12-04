# laravel-queue-rabbitmq-rs

[![crates.io](https://img.shields.io/crates/v/laravel-queue-rabbitmq-rs.svg)](https://crates.io/crates/laravel-queue-rabbitmq-rs)
[![docs.rs](https://docs.rs/laravel-queue-rabbitmq-rs/badge.svg)](https://docs.rs/laravel-queue-rabbitmq-rs)
[![ci](https://github.com/thangnm93/laravel-queue-rabbitmq-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/thangnm93/laravel-queue-rabbitmq-rs/actions/workflows/ci.yml)
[![license](https://img.shields.io/crates/l/laravel-queue-rabbitmq-rs.svg)](LICENSE.md)

A RabbitMQ queue driver for [Laravel for Rust](https://crates.io/crates/laravel-rust). It follows the PHP package
[`vladimir-yuldashev/laravel-queue-rabbitmq`](https://github.com/vyuldashev/laravel-queue-rabbitmq) v15.0.2 so that a
Rust worker and a PHP application can share the same queues, delay queues and message headers.

## Install

```toml
[dependencies]
laravel = { package = "laravel-rust", version = "0.2" }
laravel-queue-rabbitmq-rs = "0.1"
```

## Use

```rust,no_run
use laravel_queue_rabbitmq::{RabbitMqQueueServiceProvider, RabbitMqSettings, connection};

// Read the PHP package's environment variables (RABBITMQ_HOST, RABBITMQ_QUEUE, ...):
let _provider = RabbitMqQueueServiceProvider;

// Or configure the connection in code:
let settings = RabbitMqSettings::default().queue("default");
let _connection = connection(settings);
```

Register `RabbitMqQueueServiceProvider` with the application (`with_providers(|p| p.add(..))`); it registers the
`rabbitmq` driver and a `rabbitmq` connection. See [docs/usage.md](docs/usage.md).

## What it does

- Same topology as PHP: durable queues, `<queue>.delay.<ms>` delay queues with `x-message-ttl` and `x-expires`,
  optional exchange routing, failed-job rerouting, priorities and quorum queues.
- Same message format: `application/json`, persistent, `correlation_id`, `laravel.attempts` header.
- Publisher confirms: `push` returns after the broker accepted the message.
- Reconnects and retries once when the connection dropped; unacknowledged jobs return to the queue.
- TLS with rustls: CA file, client certificate, optional `verify_peer = false`.

Details: [docs/usage.md](docs/usage.md), [docs/configuration.md](docs/configuration.md),
[docs/parity.md](docs/parity.md), [docs/testing.md](docs/testing.md).

## Tests

Everything runs in Docker against a real RabbitMQ 4.3 (plain and TLS) and the real PHP package; see
[docs/testing.md](docs/testing.md).

## License

MIT, see [LICENSE.md](LICENSE.md).
