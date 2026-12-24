#!/usr/bin/env bash
set -euo pipefail

SERVICE_NAME="${SERVICE_NAME:-reddb}"
BINARY_PATH="${BINARY_PATH:-/usr/local/bin/red}"
RUN_USER="${RUN_USER:-reddb}"
RUN_GROUP="${RUN_GROUP:-reddb}"
DATA_PATH="${DATA_PATH:-/var/lib/reddb/data.rdb}"
BIND_ADDR="${BIND_ADDR:-0.0.0.0:55055}"
TRANSPORT="${TRANSPORT:-grpc}"
VAULT=""
REQUIRE_AUTH=""
CERTIFICATE_FILE=""

usage() {
  cat <<'EOF'
Install RedDB as a systemd service.

Usage:
  sudo ./scripts/install-systemd-service.sh [options]

Options:
  --binary <path>         Path to the red binary (default: /usr/local/bin/red)
  --service-name <name>   systemd unit name (default: reddb)
  --user <name>           Service user (default: reddb)
  --group <name>          Service group (default: reddb)
  --path <file>           Persistent database file (default: /var/lib/reddb/data.rdb)
  --bind <addr>           Listen address (default: 0.0.0.0:55055)
  --grpc                  Run the gRPC server (default)
  --http                  Run the HTTP server
  --vault                 Keep users in the encrypted vault
  --require-auth          Require a login
  --certificate-file <path>
                          Full path of the file with the vault certificate.
                          The unit contains only the path
  -h, --help              Show this help

A service with a login needs --vault, --require-auth and --certificate-file
together.
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --binary)
      BINARY_PATH="$2"
      shift 2
      ;;
    --service-name)
      SERVICE_NAME="$2"
      shift 2
      ;;
    --user)
      RUN_USER="$2"
      shift 2
      ;;
    --group)
      RUN_GROUP="$2"
      shift 2
      ;;
    --path)
      DATA_PATH="$2"
      shift 2
      ;;
    --bind)
      BIND_ADDR="$2"
      shift 2
      ;;
    --grpc)
      TRANSPORT="grpc"
      shift
      ;;
    --http)
      TRANSPORT="http"
      shift
      ;;
    --vault)
      VAULT="yes"
      shift
      ;;
    --require-auth)
      REQUIRE_AUTH="yes"
      shift
      ;;
    --certificate-file)
      CERTIFICATE_FILE="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

LOGIN_OPTIONS=""
ENVIRONMENT=""
if [[ -n "${VAULT}${REQUIRE_AUTH}${CERTIFICATE_FILE}" ]]; then
  MISSING=""
  [[ -n "$VAULT" ]] || MISSING+=" --vault"
  [[ -n "$REQUIRE_AUTH" ]] || MISSING+=" --require-auth"
  [[ -n "$CERTIFICATE_FILE" ]] || MISSING+=" --certificate-file <path>"
  if [[ -n "$MISSING" ]]; then
    echo "A service with a login also needs:$MISSING" >&2
    exit 1
  fi
  # Characters with a meaning in a unit are refused instead of escaped.
  if [[ ! "$CERTIFICATE_FILE" =~ ^/[A-Za-z0-9/._\ -]*$ ]]; then
    echo "--certificate-file needs a full path with letters, digits, spaces and . _ - only." >&2
    exit 1
  fi
  # The unit hides these directories from the service.
  if [[ "$CERTIFICATE_FILE" =~ ^/+(home|root|run/user|tmp|var/tmp)/ ]]; then
    echo "The service can't read a certificate file below /home, /root, /run/user, /tmp or /var/tmp. Use a path such as /etc/reddb/certificate." >&2
    exit 1
  fi
  LOGIN_OPTIONS=" --vault --require-auth"
  ENVIRONMENT="Environment=\"REDDB_CERTIFICATE_FILE=${CERTIFICATE_FILE}\""
fi

if [[ $EUID -ne 0 ]]; then
  echo "Run this script as root (sudo)." >&2
  exit 1
fi

if ! command -v systemctl >/dev/null 2>&1; then
  echo "systemctl not found. This script requires systemd." >&2
  exit 1
fi

if [[ ! -x "$BINARY_PATH" ]]; then
  echo "Binary not found or not executable: $BINARY_PATH" >&2
  exit 1
fi

service_state() {
  systemctl show --property=ActiveState,MainPID "${SERVICE_NAME}.service"
}

WAITS_FOR_CERTIFICATE=""
if [[ -n "$CERTIFICATE_FILE" && ! -s "$CERTIFICATE_FILE" ]]; then
  WAITS_FOR_CERTIFICATE="yes"
  STATE="$(service_state)"
  if [[ ! "$STATE" =~ ActiveState=(inactive|failed) ]]; then
    echo "${SERVICE_NAME}.service is running, and the certificate file is missing or empty. Nothing was changed." >&2
    echo "Save the certificate of this server's vault in that file, then run this script again." >&2
    echo "A database without a vault can't get one this way: create a new database with a login and move the data." >&2
    exit 1
  fi
fi

DATA_DIR="$(dirname "$DATA_PATH")"
UNIT_PATH="/etc/systemd/system/${SERVICE_NAME}.service"

if ! getent group "$RUN_GROUP" >/dev/null 2>&1; then
  groupadd --system "$RUN_GROUP"
fi

if ! id -u "$RUN_USER" >/dev/null 2>&1; then
  useradd --system --gid "$RUN_GROUP" --home-dir "$DATA_DIR" --shell /usr/sbin/nologin "$RUN_USER"
fi

install -d -o "$RUN_USER" -g "$RUN_GROUP" -m 0750 "$DATA_DIR"

cat >"$UNIT_PATH" <<EOF
[Unit]
Description=RedDB unified database service
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=${RUN_USER}
Group=${RUN_GROUP}
WorkingDirectory=${DATA_DIR}
${ENVIRONMENT}
ExecStart=${BINARY_PATH} server --${TRANSPORT} --path ${DATA_PATH} --bind ${BIND_ADDR}${LOGIN_OPTIONS}
Restart=always
RestartSec=2
LimitSTACK=16M
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true
ProtectControlGroups=true
ProtectKernelTunables=true
ProtectKernelModules=true
RestrictNamespaces=true
LockPersonality=true
MemoryDenyWriteExecute=true
ReadWritePaths=${DATA_DIR}

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable "${SERVICE_NAME}.service"
if [[ -n "$WAITS_FOR_CERTIFICATE" ]]; then
  cat <<EOF
Installed ${SERVICE_NAME}.service. It isn't started yet, because the certificate file is missing or empty.
Create the database with its first administrator, then start the service:

certificate=\$(sudo -u ${RUN_USER} '${BINARY_PATH}' bootstrap --path '${DATA_PATH}' --vault --username <name> --password-stdin --print-certificate) &&
  printf '%s\n' "\$certificate" | sudo install -D -m 0400 -o ${RUN_USER} -g ${RUN_GROUP} /dev/stdin '${CERTIFICATE_FILE}'
sudo systemctl start ${SERVICE_NAME}.service

The first command waits for the new password and shows what you type.
Keep a copy of the certificate: without it, nobody can open the vault.
Then remove it from this shell: unset certificate
EOF
  exit 0
fi
# Also starts a stopped service. "enable --now" leaves a running one alone.
systemctl restart "${SERVICE_NAME}.service"
STARTED="$(service_state)"
sleep 5
STATE="$(service_state)"
if [[ "$STATE" != "$STARTED" || "$STATE" != *ActiveState=active* ]]; then
  echo "${SERVICE_NAME}.service is installed with the new options, but the server stopped within 5 seconds." >&2
  echo "The reason: journalctl -u ${SERVICE_NAME}.service -n 50" >&2
  exit 1
fi

echo "Installed ${SERVICE_NAME}.service. It has been running with these options for 5 seconds."
echo "Status: systemctl status ${SERVICE_NAME}.service"
