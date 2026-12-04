//! Registration with a Laravel for Rust application.

use laravel::config::queue::ConnectionConfig;
use laravel::config::{Config, Env};
use laravel::container::Registrar;
use laravel::foundation::ServiceProvider;
use laravel::queue::Drivers;

use crate::driver::RabbitMqDriver;
use crate::settings::RabbitMqSettings;

/// The name of the driver and of the default connection.
pub const DRIVER: &str = "rabbitmq";

/// A connection configuration for the settings: `config.queue.add_connection("rabbitmq", connection(settings))`.
#[must_use]
pub fn connection(settings: RabbitMqSettings) -> ConnectionConfig {
    ConnectionConfig::Custom(ConnectionConfig::custom(DRIVER).queue(settings.queue.clone()).settings(settings))
}

/// Register the `rabbitmq` driver factory: `with_services(|app| laravel_queue_rabbitmq::extend(app.queue()))`.
pub fn extend(drivers: &mut Drivers) {
    drivers.extend(DRIVER, |_app, definition| async move {
        let settings = definition.settings::<RabbitMqSettings>()?.clone();
        RabbitMqDriver::connect(settings).await
    });
}

/// Registers the `rabbitmq` driver and a `rabbitmq` connection configured from the PHP application's environment
/// variables. The application's own configuration runs afterwards and can replace the connection.
#[derive(Clone, Copy, Debug, Default)]
pub struct RabbitMqQueueServiceProvider;

impl ServiceProvider for RabbitMqQueueServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.queue.add_connection(DRIVER, connection(RabbitMqSettings::from_env(env)));
    }

    fn register(&self, app: &mut Registrar) {
        extend(app.queue());
    }
}
