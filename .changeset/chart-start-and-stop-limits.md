---
"@reddb-io/cli": patch
---

The Helm chart gives a server 30 minutes to start (before: 150 seconds) and 10 minutes for a planned stop (before: 60 seconds). Kubernetes restarted a server whose recovery took longer than 150 seconds before it was ready. It killed a server whose last save took longer than 60 seconds. If you set `probes.startup.failureThreshold` or `terminationGracePeriodSeconds` yourself, your values stay. A server that hangs during its start is restarted after 30 minutes now, not after 150 seconds.
