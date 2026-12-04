//! Pure functions that compute the names, arguments and properties the PHP package would use.

use lapin::protocol::basic::AMQPProperties;
use lapin::types::{AMQPValue, FieldTable, LongInt, LongLongInt, ShortString};
use lapin::{BasicProperties, ExchangeKind};

use crate::settings::RabbitMqSettings;

/// Declaration arguments in declaration order, as PHP builds its argument arrays.
pub type Arguments = Vec<(String, AMQPValue)>;

/// Convert ordered arguments to a [`FieldTable`].
#[must_use]
pub fn field_table(arguments: &Arguments) -> FieldTable {
    let mut table = FieldTable::default();
    for (key, value) in arguments {
        table.insert(ShortString::from(key.as_str()), value.clone());
    }
    table
}

/// An integer as php-amqplib encodes it in the RabbitMQ dialect: `I` (int32) when it fits, `l` (int64) otherwise
/// (`AMQPAbstractCollection::encodeInt`). The type matters: RabbitMQ compares argument types when a queue is
/// declared again.
#[must_use]
pub fn int(value: i64) -> AMQPValue {
    i32::try_from(value)
        .map_or(AMQPValue::LongLongInt(LongLongInt::from(value)), |value| AMQPValue::LongInt(LongInt::from(value)))
}

fn string(value: &str) -> AMQPValue {
    AMQPValue::LongString(value.into())
}

/// PHP's `sprintf($format, $name)` for the one `%s` the options use; `%%` is a literal percent sign.
#[must_use]
pub fn sprintf(format: &str, name: &str) -> String {
    let mut out = String::with_capacity(format.len() + name.len());
    let mut chars = format.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '%' {
            match chars.peek() {
                Some('s') => {
                    chars.next();
                    out.push_str(name);
                }
                Some('%') => {
                    chars.next();
                    out.push('%');
                }
                _ => out.push('%'),
            }
        } else {
            out.push(c);
        }
    }
    out
}

impl RabbitMqSettings {
    /// The exchange: the override when given (even when empty), else the configured one
    /// (`RabbitMQQueue::getExchange`, `RabbitMQQueue.php:672-675`).
    #[must_use]
    pub fn resolve_exchange(&self, exchange: Option<&str>) -> String {
        exchange.map_or_else(|| self.exchange.clone(), str::to_owned)
    }

    /// The exchange failed messages go to (`getFailedExchange`, `RabbitMQQueue.php:699-702`).
    #[must_use]
    pub fn resolve_failed_exchange(&self, exchange: Option<&str>) -> String {
        exchange.map_or_else(|| self.failed_exchange.clone(), str::to_owned)
    }

    /// The routing key of a destination (`getRoutingKey`, `RabbitMQQueue.php:681-684`): the format with the
    /// destination substituted, without leading dots.
    #[must_use]
    pub fn routing_key(&self, destination: &str) -> String {
        sprintf(&self.exchange_routing_key, destination).trim_start_matches('.').to_owned()
    }

    /// The routing key of failed messages (`getFailedRoutingKey`, `RabbitMQQueue.php:708-711`).
    #[must_use]
    pub fn failed_routing_key_for(&self, destination: &str) -> String {
        sprintf(&self.failed_routing_key, destination).trim_start_matches('.').to_owned()
    }

    /// The exchange type: the override when not empty, else the configured one; unknown names become `direct`
    /// (`getExchangeType`, `RabbitMQQueue.php:689-694`, which looks the name up in `AMQPExchangeType`).
    #[must_use]
    pub fn resolve_exchange_type(&self, kind: Option<&str>) -> ExchangeKind {
        let name = kind.filter(|kind| !kind.is_empty()).unwrap_or(&self.exchange_type);
        match name.to_ascii_lowercase().as_str() {
            "topic" => ExchangeKind::Topic,
            "fanout" => ExchangeKind::Fanout,
            "headers" => ExchangeKind::Headers,
            _ => ExchangeKind::Direct,
        }
    }

    /// The arguments of a queue the driver declares (`getQueueArguments`, `RabbitMQQueue.php:632-654`).
    #[must_use]
    pub fn queue_arguments(&self, destination: &str) -> Arguments {
        let mut arguments = Arguments::new();
        // Quorum queues don't support priorities.
        if self.prioritize_delayed && !self.quorum {
            arguments.push(("x-max-priority".into(), int(i64::from(self.queue_max_priority))));
        }
        if self.reroute_failed {
            arguments.push(("x-dead-letter-exchange".into(), string(&self.resolve_failed_exchange(None))));
            arguments.push(("x-dead-letter-routing-key".into(), string(&self.failed_routing_key_for(destination))));
        }
        if self.quorum {
            arguments.push(("x-queue-type".into(), string("quorum")));
        }
        arguments
    }

    /// The arguments of a delay queue (`getDelayQueueArguments`, `RabbitMQQueue.php:659-667`). `ttl` is in
    /// milliseconds.
    #[must_use]
    pub fn delay_queue_arguments(&self, destination: &str, ttl: i64) -> Arguments {
        vec![
            ("x-dead-letter-exchange".into(), string(&self.resolve_exchange(None))),
            ("x-dead-letter-routing-key".into(), string(&self.routing_key(destination))),
            ("x-message-ttl".into(), int(ttl)),
            ("x-expires".into(), int(ttl * 2)),
        ]
    }

    /// The name of the delay queue for a queue and a delay in milliseconds (`RabbitMQQueue.php:202`).
    #[must_use]
    pub fn delay_queue_name(queue: &str, ttl: i64) -> String {
        format!("{queue}.delay.{ttl}")
    }
}

/// The properties of a published message (`createMessage`, `RabbitMQQueue.php:546-586`) and its correlation id.
#[must_use]
pub fn message_properties(
    settings: &RabbitMqSettings,
    payload: &str,
    attempts: u32,
) -> (BasicProperties, Option<String>) {
    let mut properties = AMQPProperties::default().with_content_type("application/json".into()).with_delivery_mode(2);

    // `$currentPayload['id'] ?? null`, used when truthy.
    let correlation_id =
        serde_json::from_str::<serde_json::Value>(payload).ok().and_then(|value| match value.get("id") {
            Some(serde_json::Value::String(id)) if !id.is_empty() && id != "0" => Some(id.clone()),
            Some(serde_json::Value::Number(id)) if id.as_i64().is_none_or(|id| id != 0) => Some(id.to_string()),
            _ => None,
        });
    if let Some(id) = &correlation_id {
        properties = properties.with_correlation_id(id.as_str().into());
    }

    if settings.prioritize_delayed {
        properties = properties.with_priority(u8::try_from(attempts).unwrap_or(u8::MAX));
    }

    let mut laravel = FieldTable::default();
    laravel.insert("attempts".into(), int(i64::from(attempts)));
    let mut headers = FieldTable::default();
    headers.insert("laravel".into(), AMQPValue::FieldTable(laravel));

    (properties.with_headers(headers), correlation_id)
}

/// The attempts recorded in a message's `laravel.attempts` header, as `RabbitMQJob::attempts()` minus one
/// (`RabbitMQJob.php:73-82`).
#[must_use]
pub fn header_attempts(properties: &BasicProperties) -> u32 {
    let Some(AMQPValue::FieldTable(laravel)) =
        properties.headers().as_ref().and_then(|headers| headers.inner().get("laravel"))
    else {
        return 0;
    };
    let value = match laravel.inner().get("attempts") {
        Some(AMQPValue::ShortShortInt(value)) => i64::from(*value),
        Some(AMQPValue::ShortShortUInt(value)) => i64::from(*value),
        Some(AMQPValue::ShortInt(value)) => i64::from(*value),
        Some(AMQPValue::ShortUInt(value)) => i64::from(*value),
        Some(AMQPValue::LongInt(value)) => i64::from(*value),
        Some(AMQPValue::LongUInt(value)) => i64::from(*value),
        Some(AMQPValue::LongLongInt(value)) => *value,
        Some(AMQPValue::LongString(value)) => value.to_string().parse().unwrap_or(0),
        _ => 0,
    };
    u32::try_from(value.max(0)).unwrap_or(u32::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sprintf_substitutes_the_destination() {
        assert_eq!(sprintf("%s.failed", "orders"), "orders.failed");
        assert_eq!(sprintf("process.%s", "orders"), "process.orders");
        assert_eq!(sprintf("100%%-%s", "x"), "100%-x");
    }

    #[test]
    fn integers_use_the_smallest_rabbitmq_type_php_would_pick() {
        assert_eq!(int(12_000), AMQPValue::LongInt(12_000));
        assert_eq!(int(i64::from(i32::MAX) + 1), AMQPValue::LongLongInt(i64::from(i32::MAX) + 1));
    }
}
