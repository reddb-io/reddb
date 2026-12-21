---
"@reddb-io/cli": patch
---

Helm chart 0.4.3 fixes pods that crashed at startup on official release images: cluster members, routers, and read replicas with `auth.enabled=true`. With `auth.enabled=false`, the default, the chart now starts pods without authentication instead of inheriting the image's required auth. It keeps required auth when you supply auth or vault settings another way, or use `config.extraEnvFrom`.
