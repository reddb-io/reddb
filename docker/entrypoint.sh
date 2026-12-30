#!/bin/sh
set -eu
_load_secret() {
    var_name=$1
    file_var="${var_name}_FILE"
    eval "file_path=\${${file_var}:-}"
    eval "current_value=\${${var_name}:-}"
    if [ -n "$current_value" ]; then
        return 0
    fi
    if [ -n "$file_path" ]; then
        if [ -r "$file_path" ]; then
            value=$(cat "$file_path" 2>/dev/null | tr -d '\r' | sed -e 's/[[:space:]]*$//')
            [ -n "$value" ] || return 0
            export "$var_name=$value"
            unset "$file_var" 2>/dev/null || true
            return 0
        else
            echo "entrypoint: ${file_var}=$file_path is set but not readable" >&2
            return 0
        fi
    fi
    lowered=$(echo "$var_name" | tr '[:upper:]' '[:lower:]')
    default_path="/run/secrets/$lowered"
    if [ -r "$default_path" ]; then
        value=$(cat "$default_path" | tr -d '\r' | sed -e 's/[[:space:]]*$//')
        export "$var_name=$value"
        return 0
    fi
}
_load_secret REDDB_CERTIFICATE
_load_secret REDDB_USERNAME
_load_secret REDDB_PASSWORD
_load_secret REDDB_ROOT_TOKEN
if [ "$(id -u)" = "0" ] && command -v su-exec >/dev/null 2>&1; then
    exec su-exec 10001:10001 /usr/local/bin/red "$@"
fi
exec /usr/local/bin/red "$@"
