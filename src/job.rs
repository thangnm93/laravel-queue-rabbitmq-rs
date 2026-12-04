//! A message a worker reserved.

use std::time::Duration;

use lapin::Channel;
use lapin::options::{BasicAckOptions, BasicRejectOptions};
use laravel::queue::{Failed, Reservation, ReservedJob};

use crate::error::{broker, fail};
use crate::queue::RabbitMqQueue;

/// A message popped with `basic_get`, which stays unacknowledged on its channel until the worker settles it.
///
/// AMQP has no visibility timeout: the broker keeps the message for this channel until it is acknowledged or the
/// channel closes, so [`renew`](ReservedJob::renew) only reports whether the channel is still open.
#[derive(Debug)]
pub struct RabbitMqJob {
    queue: RabbitMqQueue,
    channel: Channel,
    delivery_tag: u64,
    queue_name: String,
    payload: String,
    attempts: u32,
    correlation_id: Option<String>,
    redelivered: bool,
}

impl RabbitMqJob {
    #[expect(clippy::too_many_arguments, reason = "an internal constructor over the fields of a delivery")]
    pub(crate) const fn new(
        queue: RabbitMqQueue,
        channel: Channel,
        delivery_tag: u64,
        queue_name: String,
        payload: String,
        attempts: u32,
        correlation_id: Option<String>,
        redelivered: bool,
    ) -> Self {
        Self { queue, channel, delivery_tag, queue_name, payload, attempts, correlation_id, redelivered }
    }

    /// The job id: the message's `correlation_id`, which is the `id` of a JSON payload (`getJobId`,
    /// `RabbitMQJob.php:57-60`). `None` for a payload without one.
    #[must_use]
    pub fn job_id(&self) -> Option<&str> {
        self.correlation_id.as_deref()
    }

    /// Whether the broker flagged the message as redelivered.
    #[must_use]
    pub const fn redelivered(&self) -> bool {
        self.redelivered
    }

    fn open(&self) -> bool {
        self.channel.status().connected()
    }
}

impl ReservedJob for RabbitMqJob {
    fn queue(&self) -> &str {
        &self.queue_name
    }

    fn payload(&self) -> &str {
        &self.payload
    }

    fn attempts(&self) -> u32 {
        self.attempts
    }

    async fn renew(&self) -> laravel::Result<Reservation> {
        Ok(if self.open() { Reservation::Held } else { Reservation::Lost })
    }

    /// Acknowledge the message (`RabbitMQJob::delete`, `RabbitMQJob.php:102-116`).
    async fn delete(&self) -> laravel::Result<Reservation> {
        if !self.open() {
            return Ok(Reservation::Lost);
        }
        match self.channel.basic_ack(self.delivery_tag, BasicAckOptions::default()).await {
            Ok(()) => Ok(Reservation::Held),
            Err(_) if !self.open() => Ok(Reservation::Lost),
            Err(error) => Err(broker("acknowledge a message", &error)),
        }
    }

    /// Publish a copy with the attempts so far, available after `delay`, then acknowledge the original
    /// (`RabbitMQJob::release`, `RabbitMQJob.php:125-136`).
    async fn release(&self, delay: Duration) -> laravel::Result<Reservation> {
        if !self.open() {
            // The broker already put the message back; publishing a copy would duplicate it.
            return Ok(Reservation::Lost);
        }
        self.queue.later_raw(delay, &self.payload, Some(&self.queue_name), self.attempts).await?;
        self.delete().await
    }

    /// Reject without requeue, so the broker dead-letters the message when its queue has a dead-letter exchange
    /// (`RabbitMQJob::markAsFailed`, `RabbitMQJob.php:87-95`). The worker still records the failure with the
    /// application's failed jobs, as Laravel's PHP worker does.
    async fn fail(&self, _error: &laravel::Error) -> laravel::Result<Failed> {
        if !self.open() {
            return Ok(Failed::Lost);
        }
        match self.channel.basic_reject(self.delivery_tag, BasicRejectOptions { requeue: false }).await {
            Ok(()) => Ok(Failed::Removed),
            Err(_) if !self.open() => Ok(Failed::Lost),
            Err(error) => Err(fail(format!("RabbitMQ: couldn't reject a message: {error}"))),
        }
    }
}
