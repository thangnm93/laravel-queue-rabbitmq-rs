//! The framework `Driver`.

use std::time::Duration;

use laravel::queue::{Driver, QueueSizes};

use crate::job::RabbitMqJob;
use crate::queue::{PublishOptions, RabbitMqQueue};
use crate::settings::RabbitMqSettings;

/// The `rabbitmq` queue driver.
#[derive(Clone, Debug)]
pub struct RabbitMqDriver {
    queue: RabbitMqQueue,
}

impl RabbitMqDriver {
    /// Create the driver; a lazy connection (the default) connects on first use.
    ///
    /// # Errors
    ///
    /// Fails when `lazy` is off and no host accepts the connection.
    pub async fn connect(settings: RabbitMqSettings) -> laravel::Result<Self> {
        Ok(Self { queue: RabbitMqQueue::connect(settings).await? })
    }

    /// The connection-level API (declare, purge, size, raw publish).
    #[must_use]
    pub const fn queue(&self) -> &RabbitMqQueue {
        &self.queue
    }
}

impl Driver for RabbitMqDriver {
    type Job = RabbitMqJob;

    async fn push(&self, queue: &str, payload: String, delay: Duration) -> laravel::Result<()> {
        if delay.is_zero() {
            self.queue.push_raw(&payload, Some(queue), PublishOptions::default()).await?;
        } else {
            self.queue.later_raw(delay, &payload, Some(queue), 0).await?;
        }
        Ok(())
    }

    async fn bulk(&self, queue: &str, payloads: Vec<String>) -> laravel::Result<()> {
        self.queue.bulk_raw(&payloads, Some(queue)).await
    }

    /// Pop with `basic_get` from the first queue that has a message, without waiting, as the PHP package's `pop`
    /// does. The worker sleeps between empty polls.
    async fn reserve(&self, queues: &[String]) -> laravel::Result<Option<RabbitMqJob>> {
        for queue in queues {
            if let Some(job) = self.queue.pop(Some(queue)).await? {
                return Ok(Some(job));
            }
        }
        Ok(None)
    }

    async fn clear(&self, queue: &str) -> laravel::Result<u64> {
        self.queue.purge(Some(queue)).await.map(u64::from)
    }

    /// Ready messages are pending. Like the PHP package, delayed and reserved jobs are not counted: they live in
    /// delay queues and unacknowledged deliveries that a passive declare doesn't report.
    async fn sizes(&self, queue: &str) -> laravel::Result<Option<QueueSizes>> {
        let pending = self.queue.size(Some(queue)).await?;
        Ok(Some(QueueSizes { pending, ..QueueSizes::default() }))
    }
}
