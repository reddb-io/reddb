# Native record materialization oracle

112 results: eight native materialization modes over 14 deterministic entities.
Generated from `runtime/record_search.rs` at commit
`67d70a34053e99dbf7e1b53a1b238789f446cf9a`, before extraction.
Inputs: `../support/record_corpus.rs` and `../support/codec_corpus.rs`.
The oracle includes full, lean, projected and universal materialization, each
by value and by reference. Existing differences between these paths are retained.
Fields use the canonical `Value::to_json` representation; object order is ignored.
Updated for the canonical `r*` system envelope (`rcollection`, `rkind`, `rtenant`,
`rcreated_at`, `rupdated_at`) alongside non-colliding legacy aliases.

SHA-256: `b82277583d9aa4ffd6e4c48ce32017109b69337cadceaa95e16ad4af42ca98f5`.
