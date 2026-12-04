# Testing

No local Rust toolchain is needed.

```sh
docker compose -p lqr-test -f docker-compose.test.yml run --rm tests          # all tests, plain + TLS broker
scripts/php-interop.sh                                                         # PHP package <-> Rust, one broker
docker compose -p lqr-test -f docker-compose.test.yml down -v                  # clean up
```

The compose file uses an external volume `lr-cargo-registry` for the cargo cache (`docker volume create` it once).
The tests run `cargo fmt --check`-clean, clippy `-D warnings`-clean code.
