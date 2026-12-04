# Contributing

- Conventional Commits (`feat:`, `fix:`, `docs:`, `test:`, `chore:`).
- Before a PR run, in Docker (see [docs/testing.md](docs/testing.md)): `cargo fmt --all --check`,
  `cargo clippy --all-targets --all-features -- -D warnings`, `cargo test --all-targets --all-features`,
  `cargo test --doc`, `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps`.
- Release: `cargo publish --dry-run`, then `cargo publish`. `tests/php/out/` (written by the PHP interop run) is
  excluded from the package.
- Tests run against a real RabbitMQ; do not weaken assertions to make a test pass.
- Keep the public API small and mirror Laravel for Rust's naming.
