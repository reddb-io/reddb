---
"@reddb-io/cli": patch
---

Upgrade RedDB's Vector storage & search engine (`M-05` / `M-19`) with native AArch64 NEON SIMD, 4-way cache-tiled batched `f32` distance kernels (`AVX+FMA` & `NEON`, bit-identical per-candidate reduction order), and an exact-reranked `SQ8` scalar quantization cache (~4× memory & bandwidth reduction) with 4-way tiled asymmetric `f32 × u8` SIMD scoring, mathematically provable Cauchy-Schwarz exact-bound pruning (`EXACT` mode), top-`k` overfetch + exact FP32 rerank (`APPROXIMATE` mode), `MemoryPool::IndexMemory` accounting & `AllocatorPressure` shedding, `REDDB_DISABLE_VECTOR_SQ8=1` rollback switch, and live `reddb_vector_sq8_*` + `reddb_vector_simd_kernel_info` `/metrics`.
