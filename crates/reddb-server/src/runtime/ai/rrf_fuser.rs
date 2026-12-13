//! `RrfFuser` — pure Reciprocal Rank Fusion for ASK hybrid retrieval.
//!
//! Issue #398 (PRD #391): the ASK pipeline retrieves candidates from
//! multiple buckets — BM25 text search, vector similarity, graph
//! traversal — and needs a single ranked list to feed the prompt
//! assembler. RRF is the standard, parameter-light way to combine
//! ranked lists from heterogeneous scorers whose raw scores are not
//! directly comparable.
//!
//! Deep module: no I/O, no transport, no global state. The caller
//! hands in pre-ranked per-bucket lists, optional per-bucket
//! `min_score` filters, the RRF constant `k`, and the final cap.
//! The fuser returns the fused, deterministically-tied list capped
//! to `total_k`.
//!
//! ## Formula
//!
//! For each item `d` and each ranker `r`:
//!
//! ```text
//! rrf_score(d) = Σ_r 1 / (k + rank_r(d))
//! ```
//!
//! where `rank_r(d)` is 1-indexed (best item in list r is rank 1).
//! Items absent from a list contribute nothing. The convention `k=60`
//! comes from Cormack, Clarke & Büttcher 2009 and is the value used
//! by published RRF baselines (Elasticsearch, Weaviate, Qdrant) — we
//! keep it as the default but expose it for tests.
//!
//! ## Per-bucket filtering
//!
//! Each bucket carries native scores (BM25 score, cosine similarity,
//! graph traversal weight). `min_score` is applied per bucket *before*
//! fusion, because the natural threshold differs by ranker (cosine 0.7
//! ≠ BM25 0.7). Filtered items are dropped entirely; they do not
//! contribute to any other bucket's ranks.
//!
//! ## Tie-break
//!
//! When two items share an RRF score, the fused order is determined
//! by the item id (lexicographic for strings, natural for ints). This
//! makes the fuser a pure function: identical inputs produce
//! byte-identical outputs, which the ASK determinism contract (#400)
//! relies on.

use std::collections::HashMap;
use std::hash::Hash;

/// One candidate inside a per-bucket ranked list, with its native
/// score. The score is only used for `min_score` filtering — RRF
/// itself looks only at rank, not at score magnitude.
#[derive(Debug, Clone, PartialEq)]
pub struct Candidate<Id> {
    pub id: Id,
    pub score: f64,
}

/// A ranked list from one retriever (a "bucket"). Order matters —
/// position 0 is best, position 1 is second, etc.
#[derive(Debug, Clone)]
pub struct Bucket<Id> {
    pub candidates: Vec<Candidate<Id>>,
    /// Per-bucket score floor. `None` means "no filter". Applied
    /// before fusion. Use this so that BM25 0.4 and cosine 0.7 can
    /// coexist sensibly.
    pub min_score: Option<f64>,
}

/// Output of fusion: one row per surviving id, sorted by `rrf_score`
/// descending, with deterministic tie-break by id.
#[derive(Debug, Clone, PartialEq)]
pub struct FusedItem<Id> {
    pub id: Id,
    pub rrf_score: f64,
}

/// The canonical RRF constant from Cormack et al. 2009. Exposed for
/// tests; production code should pass this through unchanged.
pub const RRF_K_DEFAULT: u32 = 60;

/// Fuse per-bucket ranked lists into a single ranked list capped at
/// `total_k`. Pure function — no I/O, no clock.
///
/// `k` is the RRF constant (use [`RRF_K_DEFAULT`] = 60 in production).
/// `total_k` is the maximum number of items to return; if zero, the
/// result is empty.
pub fn fuse<Id>(buckets: &[Bucket<Id>], k: u32, total_k: usize) -> Vec<FusedItem<Id>>
where
    Id: Clone + Eq + Hash + Ord,
{
    if total_k == 0 {
        return Vec::new();
    }

    let k_f = f64::from(k);
    let mut scores: HashMap<Id, f64> = HashMap::new();

    for bucket in buckets {
        let mut rank: u32 = 0;
        for cand in &bucket.candidates {
            if let Some(floor) = bucket.min_score {
                if cand.score < floor {
                    continue;
                }
            }
            rank += 1;
            let contribution = 1.0 / (k_f + f64::from(rank));
            scores
                .entry(cand.id.clone())
                .and_modify(|s| *s += contribution)
                .or_insert(contribution);
        }
    }

    let mut fused: Vec<FusedItem<Id>> = scores
        .into_iter()
        .map(|(id, rrf_score)| FusedItem { id, rrf_score })
        .collect();

    // Descending by score; ties broken by id ascending. partial_cmp
    // is safe here because rrf_score is always a finite positive sum
    // of positive reciprocals — no NaN possible.
    fused.sort_by(|a, b| {
        b.rrf_score
            .partial_cmp(&a.rrf_score)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.id.cmp(&b.id))
    });

    fused.truncate(total_k);
    fused
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b<Id: Clone>(items: &[(Id, f64)], min_score: Option<f64>) -> Bucket<Id> {
        Bucket {
            candidates: items
                .iter()
                .cloned()
                .map(|(id, score)| Candidate { id, score })
                .collect(),
            min_score,
        }
    }
    fn near(a: f64, b: f64) -> bool {
        (a - b).abs() < 1e-12
    }

    #[test]
    fn rrf_single_list_matches_reference() {
        let out = fuse(&[b(&[("a", 1.0), ("b", 0.5), ("c", 0.1)], None)], 60, 10);
        assert_eq!(
            out.iter().map(|f| f.id).collect::<Vec<_>>(),
            vec!["a", "b", "c"]
        );
        for (i, d) in [61.0, 62.0, 63.0].into_iter().enumerate() {
            assert!(near(out[i].rrf_score, 1.0 / d));
        }
    }

    #[test]
    fn rrf_two_lists_sums_contributions() {
        let out = fuse(
            &[
                b(&[("a", 1.0), ("b", 0.9), ("c", 0.8)], None),
                b(&[("a", 0.95), ("b", 0.85), ("d", 0.7)], None),
            ],
            60,
            10,
        );
        let by_id: std::collections::HashMap<_, _> =
            out.iter().map(|f| (f.id, f.rrf_score)).collect();
        for (k, exp) in [
            ("a", 2.0 / 61.0),
            ("b", 2.0 / 62.0),
            ("c", 1.0 / 63.0),
            ("d", 1.0 / 63.0),
        ] {
            assert!(near(by_id[k], exp));
        }
        assert_eq!(
            out.iter().map(|f| f.id).collect::<Vec<_>>(),
            vec!["a", "b", "c", "d"]
        );
    }

    #[test]
    fn rrf_k_default_is_60() {
        assert_eq!(RRF_K_DEFAULT, 60);
    }

    #[test]
    fn alternate_k_changes_scores() {
        assert!(near(
            fuse(&[b(&[("a", 1.0)], None)], 1, 10)[0].rrf_score,
            0.5
        ));
    }

    #[test]
    fn total_k_caps_output() {
        let out = fuse(
            &[b(&[("a", 1.0), ("b", 0.9), ("c", 0.8), ("d", 0.7)], None)],
            60,
            2,
        );
        assert_eq!(out.iter().map(|f| f.id).collect::<Vec<_>>(), vec!["a", "b"]);
    }

    #[test]
    fn total_k_zero_returns_empty() {
        assert!(fuse(&[b(&[("a", 1.0)], None)], 60, 0).is_empty());
    }

    #[test]
    fn total_k_larger_than_candidates_returns_all() {
        assert_eq!(
            fuse(&[b(&[("a", 1.0), ("b", 0.5)], None)], 60, 100).len(),
            2
        );
    }

    #[test]
    fn min_score_drops_items_before_ranking() {
        let out = fuse(
            &[b(&[("a", 0.9), ("b", 0.4), ("c", 0.6)], Some(0.5))],
            60,
            10,
        );
        assert_eq!(out.iter().map(|f| f.id).collect::<Vec<_>>(), vec!["a", "c"]);
        assert!(near(out[0].rrf_score, 1.0 / 61.0) && near(out[1].rrf_score, 1.0 / 62.0));
    }

    #[test]
    fn min_score_independent_per_bucket() {
        let out = fuse(
            &[
                b(&[("x", 0.5), ("y", 0.3)], Some(0.4)),
                b(&[("x", 0.85), ("y", 0.6)], Some(0.7)),
            ],
            60,
            10,
        );
        assert_eq!((out.len(), out[0].id), (1, "x"));
        assert!(near(out[0].rrf_score, 2.0 / 61.0));
    }

    #[test]
    fn min_score_none_keeps_everything() {
        assert_eq!(
            fuse(&[b(&[("a", -10.0), ("b", 0.0)], None)], 60, 10).len(),
            2
        );
    }

    #[test]
    fn tie_break_is_id_ascending() {
        let out = fuse(
            &[
                b(&[("zebra", 1.0)], None),
                b(&[("apple", 1.0)], None),
                b(&[("mango", 1.0)], None),
            ],
            60,
            10,
        );
        assert_eq!(
            out.iter().map(|f| f.id).collect::<Vec<_>>(),
            vec!["apple", "mango", "zebra"]
        );
    }

    #[test]
    fn fuse_is_deterministic_across_calls() {
        let (b1, b2) = (
            b(&[("a", 1.0), ("b", 0.5)], None),
            b(&[("b", 0.9), ("c", 0.4)], None),
        );
        assert_eq!(
            fuse(&[b1.clone(), b2.clone()], 60, 10),
            fuse(&[b1, b2], 60, 10)
        );
    }

    #[test]
    fn fuse_is_order_independent_across_buckets() {
        let (b1, b2) = (
            b(&[("a", 1.0), ("b", 0.5)], None),
            b(&[("b", 0.9), ("c", 0.4)], None),
        );
        assert_eq!(
            fuse(&[b1.clone(), b2.clone()], 60, 10),
            fuse(&[b2, b1], 60, 10)
        );
    }

    #[test]
    fn empty_buckets_returns_empty() {
        assert!(fuse::<&'static str>(&[], 60, 10).is_empty());
    }

    #[test]
    fn all_empty_buckets_returns_empty() {
        assert!(fuse::<&'static str>(&[b(&[], None), b(&[], None)], 60, 10).is_empty());
    }

    #[test]
    fn duplicate_id_within_one_bucket_keeps_both_ranks() {
        let out = fuse(&[b(&[("a", 1.0), ("a", 0.5)], None)], 60, 10);
        assert_eq!(out.len(), 1);
        assert!(near(out[0].rrf_score, 1.0 / 61.0 + 1.0 / 62.0));
    }

    #[test]
    fn integer_ids_supported() {
        assert_eq!(
            fuse(
                &[
                    b(&[(1u64, 1.0), (2, 0.5)], None),
                    b(&[(2u64, 0.9), (3, 0.4)], None)
                ],
                60,
                10
            )[0]
            .id,
            2
        );
    }
}
