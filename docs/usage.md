# Usage

```rust,ignore
use laravel_queue_rabbitmq::RabbitMqQueueServiceProvider;
// application.with_providers(|p| p.add(RabbitMqQueueServiceProvider));
```

Then set `QUEUE_CONNECTION=rabbitmq` and the environment variables in [configuration.md](configuration.md).

To configure in code:

```rust,ignore
config.queue.add_connection("rabbitmq", laravel_queue_rabbitmq::connection(settings));
// and in the service registration:
laravel_queue_rabbitmq::extend(app.queue());
```

## Behaviour to know

- `reserve` uses `basic_get`: one round trip per poll, the worker's sleep is the latency.
- A job is leased until it is acked, released or failed. If the worker dies the broker requeues it and the next
  delivery counts as one more attempt.
- `release(delay)` publishes a copy (into `<queue>.delay.<ms>` when delayed) and then acks the original.
- `fail` rejects without requeue, so a configured dead-letter exchange receives the message.
- `sizes` reports pending messages only; delayed and reserved counts are not available over AMQP.
- RabbitMQ's `consumer_timeout` (30 minutes by default) closes the channel of a job that stays unacked longer.
- Delay queues expire after twice their delay (`x-expires`), exactly as in PHP.
