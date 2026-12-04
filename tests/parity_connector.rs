//! Port of upstream `tests/Feature/ConnectorTest.php` (v15.0.2): how the connection is built from options.
#![allow(missing_docs)]

mod common;

use common::{Transport, certs, queue, settings};
use laravel_queue_rabbitmq::RabbitMqQueue;

// ConnectorTest::testLazyConnection
#[tokio::test]
async fn lazy_connection() {
    let queue = queue(Transport::Plain).await;

    assert!(!queue.is_connected().await);
    assert!(queue.channel().await.unwrap().status().connected());
    assert!(queue.is_connected().await);
}

// ConnectorTest::testLazyStreamConnection: a connection built with the `default` type is lazy unless `lazy` is
// off. Here that is the `lazy` setting, both ways.
#[tokio::test]
async fn lazy_stream_connection() {
    let lazy = RabbitMqQueue::connect(settings(Transport::Plain)).await.unwrap();
    assert!(!lazy.is_connected().await);
    assert!(lazy.channel().await.unwrap().status().connected());
    assert!(lazy.is_connected().await);

    let mut eager = settings(Transport::Plain);
    eager.lazy = false;
    let eager = RabbitMqQueue::connect(eager).await.unwrap();
    assert!(eager.is_connected().await, "lazy = false connects on creation");
    assert!(eager.channel().await.unwrap().status().connected());
}

// ConnectorTest::testSslConnection (skipped upstream): verify the broker against its CA.
#[tokio::test]
async fn ssl_connection() {
    let mut settings = settings(Transport::Ssl);
    settings.lazy = false;
    let queue = RabbitMqQueue::connect(settings).await.unwrap();

    assert!(queue.is_connected().await);
    assert!(queue.channel().await.unwrap().status().connected());
}

// ConnectorTest::testNoVerificationSslConnection: PHP only asserts the config flag `verify_peer = false` reaches
// the connection. Here the flag is exercised against a broker whose certificate the configured CA did not sign.
#[tokio::test]
async fn no_verification_ssl_connection() {
    let mut untrusted = settings(Transport::Ssl);
    untrusted.ssl.cafile = Some(certs("other-ca.pem"));

    // With verification, an untrusted broker is refused...
    let mut verified = untrusted.clone();
    verified.ssl.verify_peer = true;
    let error = RabbitMqQueue::connect(verified).await.unwrap().channel().await.unwrap_err();
    assert!(
        error.to_string().to_lowercase().contains("certificate") || error.to_string().contains("connect"),
        "{error}"
    );

    // ...and without it, the connection works.
    untrusted.ssl.verify_peer = false;
    let queue = RabbitMqQueue::connect(untrusted).await.unwrap();
    assert!(queue.channel().await.unwrap().status().connected());
}

// SslQueueTest-only addition: a client certificate (`local_cert` / `local_key`) is accepted.
#[tokio::test]
async fn ssl_connection_with_a_client_certificate() {
    let mut settings = settings(Transport::Ssl);
    settings.ssl.local_cert = Some(certs("client.pem"));
    settings.ssl.local_key = Some(certs("client.key"));
    let queue = RabbitMqQueue::connect(settings).await.unwrap();

    assert!(queue.channel().await.unwrap().status().connected());
}
