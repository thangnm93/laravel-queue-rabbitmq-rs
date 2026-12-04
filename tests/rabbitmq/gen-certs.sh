#!/usr/bin/env bash
# Generates throwaway TLS material for the test broker: a CA, a server certificate for the compose host names,
# a client certificate, and a second, unrelated CA used to prove that `verify_peer` rejects an untrusted broker.
set -euo pipefail
out="${1:?usage: gen-certs.sh <output dir>}"
mkdir -p "$out"
cd "$out"

openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj "/CN=lqr-test-ca" -keyout ca.key -out ca.pem 2>/dev/null
openssl req -x509 -newkey rsa:2048 -nodes -days 30 -subj "/CN=lqr-other-ca" -keyout other-ca.key -out other-ca.pem 2>/dev/null

cat > server.ext <<EXT
subjectAltName = DNS:rabbitmq, DNS:localhost, DNS:lqr-rabbit, IP:127.0.0.1
extendedKeyUsage = serverAuth
EXT
openssl req -newkey rsa:2048 -nodes -subj "/CN=rabbitmq" -keyout server.key -out server.csr 2>/dev/null
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 30 -extfile server.ext -out server.pem 2>/dev/null

cat > client.ext <<EXT
extendedKeyUsage = clientAuth
EXT
openssl req -newkey rsa:2048 -nodes -subj "/CN=lqr-client" -keyout client.key.rsa -out client.csr 2>/dev/null
# rustls reads PKCS#8 keys.
openssl pkcs8 -topk8 -nocrypt -in client.key.rsa -out client.key
openssl x509 -req -in client.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 30 -extfile client.ext -out client.pem 2>/dev/null

chmod 644 ./*.pem ./*.key
rm -f ./*.csr ./*.srl ./*.ext client.key.rsa
ls -l
