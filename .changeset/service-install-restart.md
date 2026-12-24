---
"@reddb-io/cli": patch
---

`red service install` now restarts a service that is already running, so that new options take effect. It reports success only after the server has been running for 5 seconds. If the service runs and the certificate file is missing or empty, the command changes nothing and says so. `scripts/install-systemd-service.sh` does the same.
