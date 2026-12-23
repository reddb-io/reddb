---
"@reddb-io/cli": patch
---

Aggregates from `CA_REGISTER` and models from `MODEL_REGISTER` are now there after a restart. Before, they were gone, and `CA_QUERY` and `ML_CLASSIFY` returned `NULL` without an error. The results of an aggregate are not stored: run `CA_REFRESH` after a start. Of a model, only the active version is stored.
