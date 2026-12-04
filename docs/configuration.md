# Configuration

Empty values count as unset. Names with a PHP counterpart are read the same way.

| Variable | Default | Meaning |
| --- | --- | --- |
| `RABBITMQ_HOST` (comma separated list allowed), `RABBITMQ_PORT`, `RABBITMQ_USER`, `RABBITMQ_PASSWORD`, `RABBITMQ_VHOST` | `127.0.0.1`, 5672, `guest`, `guest`, `/` | Broker |
| `RABBITMQ_QUEUE` | `default` | Default queue |
| `RABBITMQ_LAZY` | true | Connect on first use |
| `RABBITMQ_SECURE` | false | Use TLS |
| `RABBITMQ_SSL_CAFILE`, `RABBITMQ_SSL_LOCALCERT`, `RABBITMQ_SSL_LOCALKEY`, `RABBITMQ_SSL_VERIFY_PEER` | - , - , - , true | TLS options (unencrypted PEM keys only) |
| `RABBITMQ_HEARTBEAT` | 0 | Seconds; 0 disables (php-amqplib's default) |
| `RABBITMQ_CONNECTION_TIMEOUT` | 3 | Seconds |
| `RABBITMQ_READ_WRITE_TIMEOUT` | 3 | Seconds, per broker round trip (php-amqplib's default) |
| `RABBITMQ_CONNECTION_NAME` | `laravel-rust` | Client name shown in the management UI |
| `RABBITMQ_AUTO_RECONNECT` | true | Reopen a dead connection and retry once |
| `RABBITMQ_PRIORITIZE_DELAYED` | false | Set message priority = attempts, queue `x-max-priority` |
| `RABBITMQ_QUEUE_MAX_PRIORITY` | 2 | Used only when above 1 |
| `RABBITMQ_EXCHANGE`, `RABBITMQ_EXCHANGE_TYPE`, `RABBITMQ_EXCHANGE_ROUTING_KEY` | none, `direct`, `%s` | Publish through an exchange |
| `RABBITMQ_REROUTE_FAILED`, `RABBITMQ_FAILED_EXCHANGE`, `RABBITMQ_FAILED_ROUTING_KEY` | false, none, `%s.failed` | Dead-letter failed jobs |
| `RABBITMQ_QUORUM` | false | `x-queue-type: quorum` |

The authoritative list (including exact names) is `RabbitMqSettings::from_lookup` in `src/settings.rs`.
