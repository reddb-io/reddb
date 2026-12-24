---
"@reddb-io/cli": patch
---

`red service install` can now set up a service with a login: use `--vault`, `--require-auth` and `--certificate-file <path>` together. `red service print-unit` and `scripts/install-systemd-service.sh` have the same options. If the certificate file is missing or empty, the service is installed but not started, and the command prints the next steps.
