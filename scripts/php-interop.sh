#!/usr/bin/env bash
# Runs the PHP interoperability scenario: the real PHP package (v15.0.2) and this crate on one broker.
# Needs Docker. Uses the compose project `lqr-test` (the broker is started if needed).
set -euo pipefail
cd "$(dirname "$0")/.."

compose="docker compose -p lqr-test -f docker-compose.test.yml"
prefix="lqi-$(date +%s)"
out=tests/php/out
mkdir -p "$out"
rm -f "$out"/*.json

php() { # php <step> <action> <queue> [variant]
  local step="$1"; shift
  $compose --profile php run --rm -T php php interop.php "$@" > "$out/$step.json"
  tail -n1 "$out/$step.json"
}
rust() { # rust <phase test name>
  $compose run --rm -T -e "LQR_INTEROP_PREFIX=$prefix" tests \
    "cargo test --test php_interop -- --ignored --exact $1"
}

$compose --profile php run --rm -T php composer install --no-interaction --prefer-dist --quiet
$compose up -d --wait rabbitmq

# Build the Rust phases before PHP declares anything: PHP delay queues carry `x-expires` = 2 x the delay (40 s here),
# so a cold compile between the PHP and Rust steps lets the broker delete them before Rust looks.
$compose run --rm -T tests "cargo test --test php_interop --no-run"

echo "== PHP declares its queues (default settings, options, quorum)"
php php-declare-default declare "$prefix-php"
php php-declare-opt declare "$prefix-opt" options
php php-declare-quo declare "$prefix-quo" quorum

echo "== Rust reads them, redeclares them, and declares its own first"
rust phase_1_rust_reads_and_redeclares_what_php_declared_and_declares_its_own

echo "== PHP redeclares and uses what Rust declared"
php php-redeclare-rust redeclare "$prefix-rust"
php php-redeclare-ropt redeclare "$prefix-ropt" options
php php-release release "$prefix-rust"
php php-push push "$prefix-rust"

echo "== Rust reads what PHP left"
rust phase_2_rust_reads_what_php_released_and_pushed
echo "PHP interoperability: OK"
