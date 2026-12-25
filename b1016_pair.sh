#!/usr/bin/env bash
# b1016_pair.sh RED   Both servers with the same load on the same machine, two turns, the second in the other order.
set -uo pipefail
export SERVER_CPUS=${SERVER_CPUS:-0,1} CLIENT_CPUS=${CLIENT_CPUS:-2,3}
lscpu | grep "Model name"; free -m | head -2; df -hT /tmp; sha256sum "$1"; postgres --version; bad=0
a() { python3 -u b1016_load.py "red=$1" || bad=1; }
b() { bash b1016_postgres.sh "$SERVER_CPUS" "$CLIENT_CPUS" || bad=1; }
echo "TURN 1"; a "$1"; b; echo "TURN 2"; b; a "$1"
exit $bad
