---
"@reddb-io/cli": minor
---

Add production Helm chart operability features: optional cluster witness tier StatefulSet (`cluster.witness.*`) with automatic `|witness` peer/voter wiring and NetworkPolicy isolation, router region affinity (`router.region`) and gRPC TLS mounts/metrics scraping, `PrometheusRule` alerting rules (`monitoring.prometheusRule.*`), and Grafana cluster overview dashboard ConfigMap (`monitoring.grafanaDashboard.*`).
