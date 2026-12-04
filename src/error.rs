//! Errors.

use std::fmt;

/// A broker failure, which the driver inspects to decide whether a reconnect and a retry may help.
#[derive(Debug)]
pub struct BrokerError {
    message: String,
    stale: bool,
}

impl BrokerError {
    /// Whether the connection or channel was dead, so a reconnect may help.
    #[must_use]
    pub const fn is_stale(&self) -> bool {
        self.stale
    }
}

impl fmt::Display for BrokerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for BrokerError {}

/// Build the framework error the driver returns when the broker can't be used.
pub(crate) fn fail(message: impl Into<String>) -> laravel::Error {
    laravel::abort_with(500, message)
}

/// Wrap a lapin error with what the driver was doing.
pub(crate) fn broker(action: &str, error: &lapin::Error) -> laravel::Error {
    laravel::Error::new(
        500,
        BrokerError { message: format!("RabbitMQ: couldn't {action}: {error}"), stale: is_stale(error) },
    )
}

/// Whether the framework error is a [`BrokerError`] about a dead connection or channel.
pub(crate) fn is_stale_error(error: &laravel::Error) -> bool {
    error.downcast_ref::<BrokerError>().is_some_and(BrokerError::is_stale)
}

/// Whether the error means the connection or channel is gone, so one reconnect and retry may help.
pub(crate) fn is_stale(error: &lapin::Error) -> bool {
    use lapin::ErrorKind;
    // A hard AMQP error (such as CONNECTION_FORCED when an operator closes the connection) ends the connection.
    error.is_amqp_hard_error()
        || matches!(
            error.kind(),
            ErrorKind::InvalidChannelState(..) | ErrorKind::InvalidConnectionState(_) | ErrorKind::IOError(_)
        )
}

/// Whether the broker answered 404 NOT_FOUND (missing queue or exchange).
pub(crate) fn is_not_found(error: &lapin::Error) -> bool {
    use lapin::protocol::{AMQPErrorKind, AMQPSoftError};
    matches!(
        error.kind(),
        lapin::ErrorKind::ProtocolError(error) if error.kind() == &AMQPErrorKind::Soft(AMQPSoftError::NOTFOUND)
    )
}
