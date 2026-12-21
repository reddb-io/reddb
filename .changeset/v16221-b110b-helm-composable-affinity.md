---
"@reddb-io/cli": patch
---

Compose `placement.allowedHostnames`, per-role `allowedHostnames` / `nodeAffinity`, and custom `affinity.nodeAffinity` with the Helm chart's default required `podAntiAffinity` (`charts/reddb` `0.4.1`) instead of replacing pod anti-affinity when targeting dedicated database node pools or hostnames (`B-110b`).
