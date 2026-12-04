#![doc = include_str!("../README.md")]

mod driver;
mod error;
mod job;
mod provider;
mod queue;
mod settings;
mod tls;
pub mod topology;

pub use driver::RabbitMqDriver;
pub use error::BrokerError;
pub use job::RabbitMqJob;
pub use provider::{DRIVER, RabbitMqQueueServiceProvider, connection, extend};
pub use queue::{PublishOptions, RabbitMqQueue};
pub use settings::{HostConfig, RabbitMqSettings, SslOptions, parse_bool};
