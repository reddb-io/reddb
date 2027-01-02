---
"@reddb-io/cli": patch
---

Avoid redundant legacy `timeline-history.redtimeline` filesystem probes on every replica Stage-2 apply wave while still observing live timeline promotions stored in `red.storage.metadata`. Also ensure the release workflow waits for both the native addon and platform binary optional npm packages before verifying `@reddb-io/sdk`.
