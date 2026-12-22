---
"@reddb-io/cli": patch
---

Docker examples that run without auth now publish their ports on `127.0.0.1` only, so other machines on the network cannot reach them. This covers the Compose cluster demo and the Docker quickstart. The Kubernetes example READMEs now match Helm chart 0.4.3, which turns auth on by default.
