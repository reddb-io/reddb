---
"@reddb-io/cli": patch
---

Set `primary.persistence.existingClaim` in the Helm chart to mount an existing PersistentVolumeClaim on a standalone writer. The claim stays under its owner's control.
