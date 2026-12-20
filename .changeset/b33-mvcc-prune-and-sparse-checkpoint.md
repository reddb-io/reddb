---
"@reddb-io/cli": patch
---

Fix P1 `B-33` sparse-checkpoint WAL record mismatches and dead MVCC version accumulation under high-churn `UPDATE` / `ON CONFLICT DO UPDATE` workloads: record paged WAL checkpoint proofs atomically under `vault_publication_lock` at enqueue time (with monotonic offset protection in `WalRowReferences::remember`, `immutable_paged_base()` tracking in `row_publication.rs`, and canonical post-update entity WAL encoding in `stage_range_cursor` / `try_set_key_value_pairs`), enable automatic MVCC history reclamation with bounded pre-checkpoint bursts for `Cluster` and `Serverless` deploy profiles alongside `Embedded`, and restore `checkpoint_before_statement` volume-checkpoint checks on fast literal/parameterized batch insert paths.
