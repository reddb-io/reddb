#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
lab="$(mktemp -d)"
port="${PG_TEST_TLS_PORT:-55437}"
server_pid=
cleanup() {
  if [[ -n "$server_pid" ]]; then
    kill "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
  fi
  rm -rf "$lab"
}
trap cleanup EXIT
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=localhost \
  -addext 'subjectAltName=IP:127.0.0.1' -keyout "$lab/key.pem" -out "$lab/root.crt" 2>/dev/null
export PGPASSWORD
PGPASSWORD=$(openssl rand -hex 24)
REDDB_BOOTSTRAP_PRESET=production REDDB_PG_AUTH_METHOD=scram-sha-256 REDDB_USERNAME=wiretest REDDB_PASSWORD="$PGPASSWORD" \
  REDDB_BOOTSTRAP_CERT_OUT="$lab/bootstrap.pem" \
  "${RED_BIN:-$root/target/debug/red}" server --role primary --require-auth --no-log-file --path "$lab/test.rdb" \
  --pg-bind "127.0.0.1:$port" --wire-bind 127.0.0.1:0 --http-bind 127.0.0.1:0 \
  --grpc-bind 127.0.0.1:0 --wire-tls-cert "$lab/root.crt" --wire-tls-key "$lab/key.pem" \
  >"$lab/server.log" 2>&1 &
server_pid=$!
for ((i=0; i<100; i++)); do
  if ! kill -0 "$server_pid" 2>/dev/null; then cat "$lab/server.log"; exit 1; fi
  if (echo >"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then break; fi
  sleep 0.1
done

for image in \
  postgres:17.12-alpine@sha256:f9cf3e1f0066f0eb0c48707d864f0ac5941e9ff454a072077d97a4d278d07d73 \
  postgres:18.7-alpine@sha256:0115267ab5a509022df9319c77be365cef335adb71556c75f60f5360ee247e71 \
  postgres:19.0-alpine@sha256:cac45fb483caee3668946088a1c0532db89d5285c28dbfeac889b4068296e06f
do
  modes=('sslnegotiation=postgres&channel_binding=disable' 'sslnegotiation=direct&channel_binding=require')
  if [[ "$image" != postgres:17.* ]]; then
    modes+=('sslnegotiation=direct&channel_binding=require&min_protocol_version=3.2&max_protocol_version=3.2')
  fi
  for mode in "${modes[@]}"; do
    dsn="postgres://wiretest@127.0.0.1:$port/reddb?sslmode=verify-full&sslrootcert=/root.crt&require_auth=scram-sha-256&$mode"
    result=$(docker run --rm --network host -e PGPASSWORD -v "$lab/root.crt:/root.crt:ro" \
      "$image" psql -XqAt --set=ON_ERROR_STOP=1 --dbname="$dsn" -c 'SELECT 1')
    [[ "$result" == 1 ]]
    echo "passed ${image%%@*} $mode"
  done
  publisher=$(docker run --rm --network host -e PGPASSWORD -v "$lab/root.crt:/root.crt:ro" \
    "$image" psql -XqAt --set=ON_ERROR_STOP=1 --dbname="$dsn&replication=database" -c 'IDENTIFY_SYSTEM')
  [[ "$publisher" =~ ^[0-9]+\|[1-9][0-9]*\|[0-9A-F]+/[0-9A-F]+\|reddb$ ]]
  echo "passed ${image%%@*} logical publisher identification"
  if PGPASSWORD=invalid docker run --rm --network host -e PGPASSWORD -v "$lab/root.crt:/root.crt:ro" \
      "$image" psql -XqAt --dbname="$dsn" -c 'SELECT 1' >"$lab/refusal.log" 2>&1; then
    echo "accepted incorrect SCRAM password" >&2; exit 1
  fi
  grep -Fq 'password authentication failed' "$lab/refusal.log"
done
