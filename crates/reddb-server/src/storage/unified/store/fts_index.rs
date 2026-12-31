// Disk-persisted Full-Text Search (FTS) inverted index backed by a paged secondary B-tree
// plus a lightweight in-memory delta overlay in `ContextIndex`.
//
// Back-of-the-envelope performance sketch (data plane):
// - Checkpoint build: N docs x ~40 tokens = 40N postings x ~36B key+val -> external merge-sort
//   bounded to <= 64 MiB RAM (`FtsPostingRun`), written sequentially via `bulk_insert_sorted`
//   at ~200-400 MB/s disk bandwidth with O(1) RAM per-token `df` aggregation during merge.
// - Cold `SEARCH TEXT` after reopen: 1 B-tree lookup `[0x00]` + m lookups `[0x02][t]` +
//   m sequential immutable-leaf scans `[0x01][t][0x00]..[0x01][t][0x01]` + O(limit * 4) point
//   fetches via `manager.try_get` -> ~5-30 ms (zero full-table scan vs ~37 s cold scan on 4 GiB).
// - Incremental checkpoint (`FtsDeltaPlan`): only changed entities are tokenized/diffed and
//   applied via `change_sorted` + `upsert_batch_sorted`, falling back to full rebuild above budget.

use std::cmp::{Ordering as CmpOrdering, Reverse};
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::sync::Arc;

use reddb_engine::storage::btree::{BTreeError, BorrowedLeafValue};
use reddb_engine::storage::collection_read::{CollectionCursor, PagedCollection};
use reddb_engine::storage::context_index::{
    bm25_idf, bm25_tf_component, extract_entity_tokens_for_fields_with_schema,
    CollectionOverlaySnapshot, ContextSearchHit,
};
use reddb_engine::storage::tokenization::{MAX_INDEX_TOKENS, MAX_JSON_TOKEN_BUDGET, MAX_TOKEN_LEN};
use sha2::{Digest, Sha256};

use super::checkpoint_cold_append::PostingApplyTiming;
use super::checkpoint_delta::PostingLimits;
use super::secondary_index::{
    SecondaryIndexIdentity, SecondaryIndexProjector, SECONDARY_KEY_BYTES_MAX,
};
use super::*;

pub(crate) const NAME: &str = "\0reddb/fts-tokens-v1";

const KEY_PREFIX_STATS: u8 = 0x00;
const KEY_PREFIX_POSTING: u8 = 0x01;
const KEY_PREFIX_DF: u8 = 0x02;

const STATS_VALUE_BYTES: usize = 16;
const POSTING_VALUE_BYTES: usize = 8;
const DF_VALUE_BYTES: usize = 8;
const POSTING_BATCH: usize = 4096;
const FTS_VALUE_READ_LIMIT: usize = 64;

// Worst-case UTF-8 token is MAX_TOKEN_LEN * 4 bytes (640B).
// Posting key layout: [0x01][token][0x00][entity_id_u64_be (8B)] <= 650B <= SECONDARY_KEY_BYTES_MAX.
const FTS_POSTING_KEY_BYTES_MAX: usize = 1 + MAX_TOKEN_LEN * 4 + 1 + 8;
const _: () = assert!(FTS_POSTING_KEY_BYTES_MAX <= SECONDARY_KEY_BYTES_MAX);
const _: () = assert!(STATS_VALUE_BYTES == 16);
const _: () = assert!(POSTING_VALUE_BYTES == 8);
const _: () = assert!(DF_VALUE_BYTES == 8);

fn btree_io_err(error: BTreeError) -> StoreError {
    StoreError::Io(std::io::Error::other(error.to_string()))
}

// Encodes token UTF-8 bytes so 0x00 never appears inside the token portion of a key.
// Because 0xFF never occurs in valid UTF-8, mapping 0x00 -> 0xFF is bijective and leaves
// all normal (non-NUL) UTF-8 tokens byte-for-byte unchanged while ensuring [0x00] is a
// strict, unambiguous delimiter between token and entity_id.
#[inline]
fn encode_token_bytes(token: &str, out: &mut Vec<u8>) {
    let bytes = token.as_bytes();
    if !bytes.contains(&0) {
        out.extend_from_slice(bytes);
    } else {
        out.reserve(bytes.len());
        for &byte in bytes {
            out.push(if byte == 0 { 0xFF } else { byte });
        }
    }
}

fn encode_token_owned(token: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(token.len());
    encode_token_bytes(token, &mut out);
    out
}

fn encode_posting_key_from_encoded_token(enc_token: &[u8], entity_id: EntityId) -> Vec<u8> {
    let key_len = 1 + enc_token.len() + 1 + 8;
    assert!(
        key_len <= FTS_POSTING_KEY_BYTES_MAX,
        "invariant: FTS posting key length {key_len} exceeds limit {FTS_POSTING_KEY_BYTES_MAX}"
    );
    let mut key = Vec::with_capacity(key_len);
    key.push(KEY_PREFIX_POSTING);
    key.extend_from_slice(enc_token);
    key.push(0x00);
    key.extend_from_slice(&entity_id.raw().to_be_bytes());
    key
}

fn encode_posting_key(token: &str, entity_id: EntityId) -> Vec<u8> {
    let key_len = 1 + token.len() + 1 + 8;
    assert!(
        key_len <= FTS_POSTING_KEY_BYTES_MAX,
        "invariant: FTS posting key length {key_len} exceeds limit {FTS_POSTING_KEY_BYTES_MAX}"
    );
    let mut key = Vec::with_capacity(key_len);
    key.push(KEY_PREFIX_POSTING);
    encode_token_bytes(token, &mut key);
    key.push(0x00);
    key.extend_from_slice(&entity_id.raw().to_be_bytes());
    key
}

fn encode_posting_range(token: &str) -> (Vec<u8>, Vec<u8>) {
    let mut start = Vec::with_capacity(1 + token.len() + 1);
    start.push(KEY_PREFIX_POSTING);
    encode_token_bytes(token, &mut start);
    let mut end = start.clone();
    start.push(0x00);
    end.push(0x01);
    (start, end)
}

fn encode_df_key_from_encoded_token(enc_token: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(1 + enc_token.len());
    key.push(KEY_PREFIX_DF);
    key.extend_from_slice(enc_token);
    key
}

fn encode_df_key(token: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(1 + token.len());
    key.push(KEY_PREFIX_DF);
    encode_token_bytes(token, &mut key);
    key
}

#[inline]
fn encode_stats_value(doc_count: u64, total_doc_tokens: u64) -> [u8; STATS_VALUE_BYTES] {
    assert!(
        doc_count > 0 && total_doc_tokens >= doc_count,
        "invariant: persisted FTS stats require doc_count > 0 and total_doc_tokens >= doc_count"
    );
    let mut out = [0u8; STATS_VALUE_BYTES];
    out[..8].copy_from_slice(&doc_count.to_be_bytes());
    out[8..16].copy_from_slice(&total_doc_tokens.to_be_bytes());
    out
}

#[inline]
fn decode_stats_value(bytes: &[u8]) -> Result<(u64, u64), StoreError> {
    crate::bail_if!(
        bytes.len() != STATS_VALUE_BYTES,
        StoreError::Serialization(format!(
            "invalid persisted FTS stats payload length: {}",
            bytes.len()
        ))
    );
    let doc_count = u64::from_be_bytes(
        bytes[..8]
            .try_into()
            .expect("invariant: 8-byte doc_count slice"),
    );
    let total_doc_tokens = u64::from_be_bytes(
        bytes[8..16]
            .try_into()
            .expect("invariant: 8-byte total_doc_tokens slice"),
    );
    Ok((doc_count, total_doc_tokens))
}

#[inline]
fn encode_posting_value(doc_len: u32, tf: u32) -> [u8; POSTING_VALUE_BYTES] {
    assert!(
        doc_len > 0 && tf > 0,
        "invariant: FTS posting doc_len and tf must be positive"
    );
    let mut out = [0u8; POSTING_VALUE_BYTES];
    out[..4].copy_from_slice(&doc_len.to_be_bytes());
    out[4..8].copy_from_slice(&tf.to_be_bytes());
    out
}

#[inline]
fn decode_posting_value(bytes: &[u8]) -> Result<(u32, u32), StoreError> {
    crate::bail_if!(
        bytes.len() != POSTING_VALUE_BYTES,
        StoreError::Serialization(format!(
            "invalid persisted FTS posting payload length: {}",
            bytes.len()
        ))
    );
    let doc_len = u32::from_be_bytes(
        bytes[..4]
            .try_into()
            .expect("invariant: 4-byte doc_len slice"),
    );
    let tf = u32::from_be_bytes(bytes[4..8].try_into().expect("invariant: 4-byte tf slice"));
    crate::bail_if!(
        doc_len == 0 || tf == 0,
        StoreError::Serialization("persisted FTS posting has zero doc_len or tf".into())
    );
    Ok((doc_len, tf))
}

#[inline]
fn encode_df_value(df: u64) -> [u8; DF_VALUE_BYTES] {
    assert!(df > 0, "invariant: persisted FTS df must be positive");
    df.to_be_bytes()
}

#[inline]
fn decode_df_value(bytes: &[u8]) -> Result<u64, StoreError> {
    crate::bail_if!(
        bytes.len() != DF_VALUE_BYTES,
        StoreError::Serialization(format!(
            "invalid persisted FTS df payload length: {}",
            bytes.len()
        ))
    );
    let df = u64::from_be_bytes(bytes.try_into().expect("invariant: 8-byte df slice"));
    crate::bail_if!(
        df == 0,
        StoreError::Serialization("persisted FTS df entry must be non-zero".into())
    );
    Ok(df)
}

#[inline]
fn posting_key_token(key: &[u8]) -> &[u8] {
    assert!(
        key.len() >= 10 && key[0] == KEY_PREFIX_POSTING && key[key.len() - 9] == 0x00,
        "invariant: malformed FTS posting key"
    );
    &key[1..key.len() - 9]
}

fn borrowed_leaf_bytes<'a>(val: &'a BorrowedLeafValue<'a>) -> Result<&'a [u8], StoreError> {
    match val {
        BorrowedLeafValue::Raw(bytes) => Ok(bytes),
        BorrowedLeafValue::Owned(bytes) => Ok(bytes.as_slice()),
        BorrowedLeafValue::SharedVocab { .. } => Err(StoreError::Serialization(
            "unexpected shared-vocab payload in persisted FTS B-tree".into(),
        )),
    }
}

pub(crate) fn fts_identity(
    fields: Option<&[String]>,
    schema: Option<&[String]>,
) -> SecondaryIndexIdentity {
    let mut digest = Sha256::new();
    digest.update(b"reddb:fts:tokens:v1");
    digest.update((MAX_INDEX_TOKENS as u64).to_be_bytes());
    digest.update((MAX_TOKEN_LEN as u64).to_be_bytes());
    digest.update((MAX_JSON_TOKEN_BUDGET as u64).to_be_bytes());
    match fields {
        None => {
            digest.update([0u8]);
        }
        Some(selected) => {
            digest.update([1u8]);
            digest.update((selected.len() as u64).to_be_bytes());
            for field in selected {
                digest.update((field.len() as u64).to_be_bytes());
                digest.update(field.as_bytes());
                let position = schema.and_then(|cols| {
                    cols.iter()
                        .position(|c| c == field)
                        .or_else(|| cols.iter().position(|c| c.eq_ignore_ascii_case(field)))
                });
                match position {
                    Some(idx) => {
                        digest.update([1u8]);
                        digest.update((idx as u64).to_be_bytes());
                    }
                    None => {
                        digest.update([0u8]);
                    }
                }
            }
        }
    }
    SecondaryIndexIdentity {
        codec_version: 1,
        definition: digest.finalize().into(),
    }
}

pub(crate) struct FtsTokenProjector {
    fields: Option<Arc<[String]>>,
    schema: Option<Arc<Vec<String>>>,
}

impl FtsTokenProjector {
    pub(crate) fn new(fields: Option<Arc<[String]>>, schema: Option<Arc<Vec<String>>>) -> Self {
        Self { fields, schema }
    }

    pub(crate) fn extract_doc(&self, entity: &UnifiedEntity) -> Option<(u32, Vec<String>)> {
        if entity.xmax != 0 {
            return None;
        }
        let mut tokens = extract_entity_tokens_for_fields_with_schema(
            entity,
            self.fields.as_deref(),
            self.schema.as_deref().map(Vec::as_slice),
        );
        tokens.sort_unstable();
        tokens.dedup();
        let doc_len =
            u32::try_from(tokens.len().max(1)).expect("invariant: entity token count fits in u32");
        Some((doc_len, tokens))
    }
}

impl SecondaryIndexProjector for FtsTokenProjector {
    fn project(
        &self,
        _entity: &UnifiedEntity,
        _key: &mut [u8; SECONDARY_KEY_BYTES_MAX],
    ) -> Result<Option<usize>, StoreError> {
        Ok(None)
    }

    fn is_multi_entry(&self) -> bool {
        true
    }

    fn project_entries(
        &self,
        entity: &UnifiedEntity,
        out: &mut Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<(), StoreError> {
        let Some((doc_len, tokens)) = self.extract_doc(entity) else {
            return Ok(());
        };
        let payload = encode_posting_value(doc_len, 1);
        out.reserve(tokens.len());
        for token in &tokens {
            out.push((encode_posting_key(token, entity.id), payload.to_vec()));
        }
        Ok(())
    }

    fn project_fts_doc(&self, entity: &UnifiedEntity) -> Option<(u32, Vec<String>)> {
        self.extract_doc(entity)
    }
}

struct DfSink {
    entries: Vec<(Vec<u8>, Vec<u8>)>,
    bytes: usize,
    budget_bytes: usize,
    spilled: Option<Arc<BTree>>,
}

impl DfSink {
    fn new(budget_bytes: usize) -> Self {
        Self {
            entries: Vec::new(),
            bytes: 0,
            budget_bytes: budget_bytes.max(64 * 1024),
            spilled: None,
        }
    }

    fn push(&mut self, enc_token: &[u8], df: u64, pager: &Arc<Pager>) -> Result<(), StoreError> {
        if enc_token.is_empty() || df == 0 {
            return Ok(());
        }
        let key = encode_df_key_from_encoded_token(enc_token);
        let val = encode_df_value(df).to_vec();
        self.bytes = self
            .bytes
            .saturating_add(key.len() + val.len() + std::mem::size_of::<(Vec<u8>, Vec<u8>)>());
        self.entries.push((key, val));
        if self.bytes >= self.budget_bytes {
            self.flush_to_spill(pager)?;
        }
        Ok(())
    }

    fn flush_to_spill(&mut self, pager: &Arc<Pager>) -> Result<(), StoreError> {
        if self.entries.is_empty() {
            return Ok(());
        }
        let spill_tree = match self.spilled.as_ref() {
            Some(tree) => Arc::clone(tree),
            None => {
                let tree = UnifiedStore::new_derived_btree(pager)?;
                self.spilled = Some(Arc::clone(&tree));
                tree
            }
        };
        for chunk in self.entries.chunks(POSTING_BATCH) {
            spill_tree.bulk_insert_sorted(chunk).map_err(btree_io_err)?;
        }
        self.entries.clear();
        self.bytes = 0;
        Ok(())
    }

    fn finish(mut self, store: &UnifiedStore, target: &BTree) -> Result<(), StoreError> {
        if let Some(spilled) = self.spilled.take() {
            for chunk in self.entries.chunks(POSTING_BATCH) {
                spilled.bulk_insert_sorted(chunk).map_err(btree_io_err)?;
            }
            self.entries.clear();
            let mut cursor = spilled.cursor_first_frozen().map_err(btree_io_err)?;
            let mut batch = Vec::with_capacity(POSTING_BATCH);
            while let Some(entry) = cursor.next().map_err(btree_io_err)? {
                batch.push(entry);
                if batch.len() == POSTING_BATCH {
                    target.bulk_insert_sorted(&batch).map_err(btree_io_err)?;
                    batch.clear();
                }
            }
            if !batch.is_empty() {
                target.bulk_insert_sorted(&batch).map_err(btree_io_err)?;
            }
            drop(cursor);
            store.retire_btree(spilled);
            return Ok(());
        }
        for chunk in self.entries.chunks(POSTING_BATCH) {
            target.bulk_insert_sorted(chunk).map_err(btree_io_err)?;
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct FtsPostingRun {
    key_bytes: Vec<u8>,
    entries: Vec<(u32, u16, u32, u32)>,
    doc_count: u64,
    total_doc_tokens: u64,
    spilled: Vec<Arc<BTree>>,
}

impl FtsPostingRun {
    pub(super) fn push_entity(
        &mut self,
        entity: &UnifiedEntity,
        projector: &dyn SecondaryIndexProjector,
        pager: &Arc<Pager>,
        run_bytes: usize,
    ) -> Result<(), StoreError> {
        let Some((doc_len, tokens)) = projector.project_fts_doc(entity) else {
            return Ok(());
        };
        self.doc_count = self
            .doc_count
            .checked_add(1)
            .expect("invariant: FTS doc_count overflow");
        self.total_doc_tokens = self
            .total_doc_tokens
            .checked_add(u64::from(doc_len))
            .expect("invariant: FTS total_doc_tokens overflow");
        let id_bytes = entity.id.raw().to_be_bytes();
        for token in &tokens {
            if self.key_bytes.len() > (u32::MAX as usize) / 2 {
                self.spill(pager)?;
            }
            let start = u32::try_from(self.key_bytes.len())
                .expect("invariant: FTS run key buffer offset fits in u32");
            self.key_bytes.push(KEY_PREFIX_POSTING);
            encode_token_bytes(token, &mut self.key_bytes);
            self.key_bytes.push(0x00);
            self.key_bytes.extend_from_slice(&id_bytes);
            let length_usize = self.key_bytes.len() - start as usize;
            assert!(
                length_usize <= FTS_POSTING_KEY_BYTES_MAX,
                "invariant: FTS posting key exceeds maximum length"
            );
            let length =
                u16::try_from(length_usize).expect("invariant: FTS posting key length fits in u16");
            self.entries.push((start, length, doc_len, 1));
        }
        if self.bytes() >= run_bytes {
            self.spill(pager)?;
        }
        Ok(())
    }

    pub(super) fn bytes(&self) -> usize {
        self.key_bytes.len() + self.entries.len() * std::mem::size_of::<(u32, u16, u32, u32)>()
    }

    pub(super) fn spill(&mut self, pager: &Arc<Pager>) -> Result<(), StoreError> {
        if self.entries.is_empty() {
            return Ok(());
        }
        let tree = UnifiedStore::new_derived_btree(pager)?;
        self.write_sorted_postings(&tree)?;
        self.spilled.push(tree);
        Ok(())
    }

    fn write_sorted_postings(&mut self, tree: &BTree) -> Result<(), StoreError> {
        let key_bytes = &self.key_bytes;
        let key_of = |&(start, len, _, _): &(u32, u16, u32, u32)| {
            &key_bytes[start as usize..start as usize + usize::from(len)]
        };
        self.entries
            .sort_unstable_by(|a, b| key_of(a).cmp(key_of(b)));
        for chunk in self.entries.chunks(POSTING_BATCH) {
            let items: Vec<(Vec<u8>, Vec<u8>)> = chunk
                .iter()
                .map(|entry| {
                    (
                        key_of(entry).to_vec(),
                        encode_posting_value(entry.2, entry.3).to_vec(),
                    )
                })
                .collect();
            tree.bulk_insert_sorted(&items).map_err(btree_io_err)?;
        }
        self.entries.clear();
        self.key_bytes.clear();
        Ok(())
    }

    pub(super) fn finish(
        mut self,
        store: &UnifiedStore,
        pager: &Arc<Pager>,
        tree: &BTree,
        run_bytes: usize,
    ) -> Result<(), StoreError> {
        if self.doc_count == 0 {
            self.discard(store);
            return Ok(());
        }
        let mut batch: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(POSTING_BATCH);
        batch.push((
            vec![KEY_PREFIX_STATS],
            encode_stats_value(self.doc_count, self.total_doc_tokens).to_vec(),
        ));
        let mut df_sink = DfSink::new(run_bytes / 4);
        let mut cur_token: Vec<u8> = Vec::new();
        let mut cur_df: u64 = 0;

        let push_posting = |key: Vec<u8>,
                            val: Vec<u8>,
                            batch: &mut Vec<(Vec<u8>, Vec<u8>)>,
                            df_sink: &mut DfSink,
                            cur_token: &mut Vec<u8>,
                            cur_df: &mut u64|
         -> Result<(), StoreError> {
            let token = posting_key_token(&key);
            if *cur_df > 0 && cur_token.as_slice() == token {
                *cur_df = cur_df
                    .checked_add(1)
                    .expect("invariant: FTS token df overflow");
            } else {
                if *cur_df > 0 {
                    df_sink.push(cur_token, *cur_df, pager)?;
                }
                cur_token.clear();
                cur_token.extend_from_slice(token);
                *cur_df = 1;
            }
            batch.push((key, val));
            if batch.len() == POSTING_BATCH {
                tree.bulk_insert_sorted(batch).map_err(btree_io_err)?;
                batch.clear();
            }
            Ok(())
        };

        if self.spilled.is_empty() {
            let key_bytes = &self.key_bytes;
            let key_of = |&(start, len, _, _): &(u32, u16, u32, u32)| {
                &key_bytes[start as usize..start as usize + usize::from(len)]
            };
            self.entries
                .sort_unstable_by(|a, b| key_of(a).cmp(key_of(b)));
            for entry in &self.entries {
                let key = key_of(entry).to_vec();
                let val = encode_posting_value(entry.2, entry.3).to_vec();
                push_posting(
                    key,
                    val,
                    &mut batch,
                    &mut df_sink,
                    &mut cur_token,
                    &mut cur_df,
                )?;
            }
            self.entries.clear();
            self.key_bytes.clear();
        } else {
            self.spill(pager)?;
            let mut cursors = Vec::with_capacity(self.spilled.len());
            let mut heads: BinaryHeap<Reverse<(Vec<u8>, Vec<u8>, usize)>> =
                BinaryHeap::with_capacity(self.spilled.len());
            for (run_idx, spilled) in self.spilled.iter().enumerate() {
                let mut cursor = spilled.cursor_first_frozen().map_err(btree_io_err)?;
                if let Some((key, val)) = cursor.next().map_err(btree_io_err)? {
                    heads.push(Reverse((key, val, run_idx)));
                }
                cursors.push(cursor);
            }
            while let Some(Reverse((key, val, run_idx))) = heads.pop() {
                push_posting(
                    key,
                    val,
                    &mut batch,
                    &mut df_sink,
                    &mut cur_token,
                    &mut cur_df,
                )?;
                if let Some((next_key, next_val)) = cursors[run_idx].next().map_err(btree_io_err)? {
                    heads.push(Reverse((next_key, next_val, run_idx)));
                }
            }
            drop(cursors);
            self.discard(store);
        }

        if cur_df > 0 {
            df_sink.push(&cur_token, cur_df, pager)?;
        }
        if !batch.is_empty() {
            tree.bulk_insert_sorted(&batch).map_err(btree_io_err)?;
            batch.clear();
        }
        df_sink.finish(store, tree)?;
        Ok(())
    }

    pub(super) fn discard(self, store: &UnifiedStore) {
        for spilled in self.spilled {
            store.retire_btree(spilled);
        }
    }
}

#[derive(Default)]
struct ValidatedFtsDelta {
    removed: Vec<Vec<u8>>,
    added: Vec<(Vec<u8>, Vec<u8>)>,
    upserts: Vec<(Vec<u8>, Vec<u8>)>,
}

pub(super) struct FtsDeltaPlan {
    doc_count_delta: i128,
    total_doc_tokens_delta: i128,
    removed_postings: Vec<Vec<u8>>,
    added_postings: Vec<(Vec<u8>, Vec<u8>)>,
    updated_postings: Vec<(Vec<u8>, Vec<u8>)>,
    df_deltas: BTreeMap<Vec<u8>, i64>,
    change_count: usize,
    payload_bytes: usize,
    limits: PostingLimits,
    validated: Option<ValidatedFtsDelta>,
}

impl FtsDeltaPlan {
    pub(super) fn new(limits: PostingLimits) -> Self {
        Self {
            doc_count_delta: 0,
            total_doc_tokens_delta: 0,
            removed_postings: Vec::new(),
            added_postings: Vec::new(),
            updated_postings: Vec::new(),
            df_deltas: BTreeMap::new(),
            change_count: 0,
            payload_bytes: 0,
            limits,
            validated: None,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.doc_count_delta == 0
            && self.total_doc_tokens_delta == 0
            && self.removed_postings.is_empty()
            && self.added_postings.is_empty()
            && self.updated_postings.is_empty()
    }

    pub(super) fn len(&self) -> usize {
        self.change_count
    }

    fn retained_bytes(&self) -> usize {
        self.change_count
            .saturating_mul(std::mem::size_of::<(Vec<u8>, Vec<u8>)>())
            .saturating_add(self.payload_bytes)
    }

    fn account_change(&mut self, bytes: usize) -> bool {
        if self.change_count >= self.limits.entries {
            return super::checkpoint_delta::refused("more FTS entries changed than a delta takes");
        }
        self.change_count += 1;
        self.payload_bytes = self.payload_bytes.saturating_add(bytes);
        if self.retained_bytes() > self.limits.bytes {
            return super::checkpoint_delta::refused(
                "the changed FTS entries take more memory than a delta may",
            );
        }
        true
    }

    pub(super) fn add_entity_diff(
        &mut self,
        id: EntityId,
        old: Option<&UnifiedEntity>,
        new: Option<&UnifiedEntity>,
        projector: &dyn SecondaryIndexProjector,
    ) -> Result<bool, StoreError> {
        let old_doc = old.and_then(|entity| projector.project_fts_doc(entity));
        let new_doc = new.and_then(|entity| projector.project_fts_doc(entity));
        if old_doc == new_doc {
            return Ok(true);
        }
        let (old_len, old_tokens) = match old_doc {
            Some((len, tokens)) => {
                self.doc_count_delta -= 1;
                self.total_doc_tokens_delta -= i128::from(len);
                (Some(len), tokens)
            }
            None => (None, Vec::new()),
        };
        let (new_len, new_tokens) = match new_doc {
            Some((len, tokens)) => {
                self.doc_count_delta += 1;
                self.total_doc_tokens_delta += i128::from(len);
                (Some(len), tokens)
            }
            None => (None, Vec::new()),
        };
        let new_payload = new_len.map(|len| encode_posting_value(len, 1));
        let mut oi = 0usize;
        let mut ni = 0usize;
        while oi < old_tokens.len() || ni < new_tokens.len() {
            let cmp = match (old_tokens.get(oi), new_tokens.get(ni)) {
                (Some(o), Some(n)) => o.cmp(n),
                (Some(_), None) => CmpOrdering::Less,
                (None, Some(_)) => CmpOrdering::Greater,
                (None, None) => break,
            };
            match cmp {
                CmpOrdering::Less => {
                    let enc = encode_token_owned(&old_tokens[oi]);
                    let key = encode_posting_key_from_encoded_token(&enc, id);
                    if !self.account_change(key.capacity()) {
                        return Ok(false);
                    }
                    self.removed_postings.push(key);
                    *self.df_deltas.entry(enc).or_insert(0) -= 1;
                    oi += 1;
                }
                CmpOrdering::Greater => {
                    let enc = encode_token_owned(&new_tokens[ni]);
                    let key = encode_posting_key_from_encoded_token(&enc, id);
                    let val = new_payload
                        .expect("invariant: new_tokens non-empty requires new_len")
                        .to_vec();
                    if !self.account_change(key.capacity() + val.capacity()) {
                        return Ok(false);
                    }
                    self.added_postings.push((key, val));
                    *self.df_deltas.entry(enc).or_insert(0) += 1;
                    ni += 1;
                }
                CmpOrdering::Equal => {
                    if old_len != new_len {
                        let key = encode_posting_key(&new_tokens[ni], id);
                        let val = new_payload
                            .expect("invariant: matching token requires new_len")
                            .to_vec();
                        if !self.account_change(key.capacity() + val.capacity()) {
                            return Ok(false);
                        }
                        self.updated_postings.push((key, val));
                    }
                    oi += 1;
                    ni += 1;
                }
            }
        }
        Ok(true)
    }

    pub(super) fn validate_against_tree(&mut self, tree: &BTree) -> Result<bool, StoreError> {
        if self.is_empty() {
            self.validated = Some(ValidatedFtsDelta::default());
            return Ok(true);
        }
        self.removed_postings.sort_unstable();
        self.added_postings.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        self.updated_postings.sort_unstable_by(|a, b| a.0.cmp(&b.0));

        // 1. Validate [0x00] corpus stats transition.
        let (old_doc_count, old_total_tokens) = match tree
            .get_with_budget(&[KEY_PREFIX_STATS], FTS_VALUE_READ_LIMIT)
            .map_err(btree_io_err)?
        {
            Some(bytes) => decode_stats_value(&bytes)?,
            None => (0, 0),
        };
        let Some(new_doc_count) = i128::from(old_doc_count)
            .checked_add(self.doc_count_delta)
            .and_then(|v| u64::try_from(v).ok())
        else {
            return Ok(super::checkpoint_delta::refused(
                "FTS doc_count delta underflowed or overflowed",
            ));
        };
        let Some(new_total_tokens) = i128::from(old_total_tokens)
            .checked_add(self.total_doc_tokens_delta)
            .and_then(|v| u64::try_from(v).ok())
        else {
            return Ok(super::checkpoint_delta::refused(
                "FTS total_doc_tokens delta underflowed or overflowed",
            ));
        };
        if (new_doc_count == 0 && new_total_tokens != 0)
            || (new_doc_count > 0 && new_total_tokens < new_doc_count)
        {
            return Ok(super::checkpoint_delta::refused(
                "FTS corpus stats invariant violated during delta",
            ));
        }

        // 2. Validate [0x01] posting transitions against persisted B-tree.
        if !self.removed_postings.is_empty() {
            let mut probe = tree.sorted_probe();
            for key in &self.removed_postings {
                if !probe.contains(key).map_err(btree_io_err)? {
                    return Ok(super::checkpoint_delta::refused(
                        "an FTS posting to remove does not exist in the published tree",
                    ));
                }
            }
        }
        if !self.updated_postings.is_empty() {
            let mut probe = tree.sorted_probe();
            for (key, _) in &self.updated_postings {
                if !probe.contains(key).map_err(btree_io_err)? {
                    return Ok(super::checkpoint_delta::refused(
                        "an FTS posting to update does not exist in the published tree",
                    ));
                }
            }
        }
        if !self.added_postings.is_empty() {
            let mut probe = tree.sorted_probe();
            for (key, _) in &self.added_postings {
                if probe.contains(key).map_err(btree_io_err)? {
                    return Ok(super::checkpoint_delta::refused(
                        "an FTS posting to insert already exists in the published tree",
                    ));
                }
            }
        }

        // 3. Validate [0x02] df counter transitions in sorted token order.
        let mut df_removed: Vec<Vec<u8>> = Vec::new();
        let mut df_added: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut df_upserts: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let mut df_probe = tree.sorted_probe();
        for (enc_token, &delta) in &self.df_deltas {
            if delta == 0 {
                continue;
            }
            let df_key = encode_df_key_from_encoded_token(enc_token);
            let old_df = match df_probe
                .get(&df_key, FTS_VALUE_READ_LIMIT)
                .map_err(btree_io_err)?
            {
                Some(bytes) => decode_df_value(&bytes)?,
                None => 0,
            };
            let Some(new_df) = i128::from(old_df)
                .checked_add(i128::from(delta))
                .and_then(|v| u64::try_from(v).ok())
            else {
                return Ok(super::checkpoint_delta::refused(
                    "FTS token df delta underflowed or overflowed",
                ));
            };
            match (old_df > 0, new_df > 0) {
                (true, false) => df_removed.push(df_key),
                (false, true) => df_added.push((df_key, encode_df_value(new_df).to_vec())),
                (true, true) => df_upserts.push((df_key, encode_df_value(new_df).to_vec())),
                (false, false) => {}
            }
        }

        // 4. Assemble strictly sorted [0x00] < [0x01] < [0x02] change lists.
        let mut removed = Vec::with_capacity(1 + self.removed_postings.len() + df_removed.len());
        let mut added = Vec::with_capacity(1 + self.added_postings.len() + df_added.len());
        let mut upserts = Vec::with_capacity(1 + self.updated_postings.len() + df_upserts.len());

        match (old_doc_count > 0, new_doc_count > 0) {
            (true, false) => removed.push(vec![KEY_PREFIX_STATS]),
            (false, true) => added.push((
                vec![KEY_PREFIX_STATS],
                encode_stats_value(new_doc_count, new_total_tokens).to_vec(),
            )),
            (true, true)
                if new_doc_count != old_doc_count || new_total_tokens != old_total_tokens =>
            {
                upserts.push((
                    vec![KEY_PREFIX_STATS],
                    encode_stats_value(new_doc_count, new_total_tokens).to_vec(),
                ));
            }
            _ => {}
        }
        removed.extend(self.removed_postings.iter().cloned());
        removed.extend(df_removed);
        added.extend(self.added_postings.iter().cloned());
        added.extend(df_added);
        upserts.extend(self.updated_postings.iter().cloned());
        upserts.extend(df_upserts);

        assert!(
            removed.windows(2).all(|w| w[0] < w[1]),
            "invariant: FTS delta removed keys must be strictly sorted"
        );
        assert!(
            added.windows(2).all(|w| w[0].0 < w[1].0),
            "invariant: FTS delta added keys must be strictly sorted"
        );
        assert!(
            upserts.windows(2).all(|w| w[0].0 < w[1].0),
            "invariant: FTS delta upsert keys must be strictly sorted"
        );
        self.validated = Some(ValidatedFtsDelta {
            removed,
            added,
            upserts,
        });
        Ok(true)
    }

    pub(super) fn apply(mut self, tree: &BTree) -> Result<PostingApplyTiming, StoreError> {
        let validated = self
            .validated
            .take()
            .expect("invariant: FtsDeltaPlan must be validated before apply");
        let inserted = validated.added.len() + validated.upserts.len();
        let removed_count = validated.removed.len();
        if !validated.removed.is_empty() || !validated.added.is_empty() {
            let removed_refs: Vec<&[u8]> = validated.removed.iter().map(Vec::as_slice).collect();
            crate::bail_if!(
                !tree
                    .change_sorted(&removed_refs, &validated.added)
                    .map_err(btree_io_err)?,
                StoreError::Serialization("validated FTS index entry disappeared".into())
            );
        }
        if !validated.upserts.is_empty() {
            tree.upsert_batch_sorted(&validated.upserts)
                .map_err(btree_io_err)?;
        }
        Ok(PostingApplyTiming {
            inserted,
            removed: removed_count,
            bulk_trees: 0,
            sorted_trees: u64::from(inserted > 0 || removed_count > 0),
        })
    }
}

pub(super) fn verify_persisted_fts_index(
    data: &Arc<BTree>,
    fts_tree: &Arc<BTree>,
    projector: &dyn SecondaryIndexProjector,
    format_version: u32,
    limit_bytes: usize,
) -> Result<Option<String>, StoreError> {
    let source = PagedCollection::new(Arc::clone(data));
    let mut cursor = source.scan()?;
    let mut expected_doc_count: u64 = 0;
    let mut expected_total_tokens: u64 = 0;
    let mut expected_postings: u64 = 0;
    let mut expected_df: BTreeMap<Vec<u8>, u64> = BTreeMap::new();

    while let Some(record) = cursor.next_record(limit_bytes)? {
        let (entity, _) = record.decode_with_budget(format_version, limit_bytes)?;
        let Some((doc_len, tokens)) = projector.project_fts_doc(&entity) else {
            continue;
        };
        expected_doc_count += 1;
        expected_total_tokens += u64::from(doc_len);
        let expected_val = encode_posting_value(doc_len, 1);
        for token in &tokens {
            let enc = encode_token_owned(token);
            let posting_key = encode_posting_key_from_encoded_token(&enc, entity.id);
            match fts_tree.get_with_budget(&posting_key, limit_bytes) {
                Ok(Some(val)) if val.as_slice() == expected_val => {
                    expected_postings += 1;
                    *expected_df.entry(enc).or_insert(0) += 1;
                }
                Ok(_) => {
                    return Ok(Some(format!(
                        "missing or invalid FTS posting for entity {} token {:?}",
                        entity.id.raw(),
                        token
                    )));
                }
                Err(error) => return Ok(Some(format!("FTS index posting read failed: {error}"))),
            }
        }
    }

    match fts_tree.get_with_budget(&[KEY_PREFIX_STATS], limit_bytes) {
        Ok(None) if expected_doc_count == 0 => {}
        Ok(Some(bytes)) if expected_doc_count > 0 => {
            let (actual_docs, actual_tokens) = decode_stats_value(&bytes)?;
            if actual_docs != expected_doc_count || actual_tokens != expected_total_tokens {
                return Ok(Some(format!(
                    "FTS stats mismatch: expected ({expected_doc_count}, {expected_total_tokens}), found ({actual_docs}, {actual_tokens})"
                )));
            }
        }
        Ok(other) => {
            return Ok(Some(format!(
                "FTS stats entry presence mismatch: expected doc_count={expected_doc_count}, found {other:?}"
            )));
        }
        Err(error) => return Ok(Some(format!("FTS stats read failed: {error}"))),
    }

    for (enc_token, exp_df) in &expected_df {
        let df_key = encode_df_key_from_encoded_token(enc_token);
        match fts_tree.get_with_budget(&df_key, limit_bytes) {
            Ok(Some(bytes)) => {
                let actual_df = decode_df_value(&bytes)?;
                if actual_df != *exp_df {
                    return Ok(Some(format!(
                        "FTS df mismatch: expected {exp_df}, found {actual_df}"
                    )));
                }
            }
            Ok(None) => return Ok(Some("missing persisted FTS df entry".into())),
            Err(error) => return Ok(Some(format!("FTS df read failed: {error}"))),
        }
    }

    let expected_total_entries = u64::from(expected_doc_count > 0)
        + expected_postings
        + u64::try_from(expected_df.len()).expect("invariant: df map len fits in u64");
    let mut tree_cursor = fts_tree.cursor_first_frozen().map_err(btree_io_err)?;
    let mut actual_total_entries: u64 = 0;
    while tree_cursor.skip_next().map_err(btree_io_err)? {
        actual_total_entries += 1;
    }
    if actual_total_entries != expected_total_entries {
        return Ok(Some(format!(
            "FTS entry count mismatch: expected {expected_total_entries}, found {actual_total_entries}"
        )));
    }
    Ok(None)
}

#[derive(Debug, Clone, Copy)]
struct RankedTfCandidate {
    entity_id: EntityId,
    tf_component: f32,
}

impl PartialEq for RankedTfCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.tf_component.to_bits() == other.tf_component.to_bits()
            && self.entity_id == other.entity_id
    }
}

impl Eq for RankedTfCandidate {}

impl Ord for RankedTfCandidate {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        other
            .tf_component
            .total_cmp(&self.tf_component)
            .then_with(|| self.entity_id.raw().cmp(&other.entity_id.raw()))
    }
}

impl PartialOrd for RankedTfCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

#[inline]
fn push_bounded_candidate(
    heap: &mut BinaryHeap<RankedTfCandidate>,
    candidate: RankedTfCandidate,
    max_results: usize,
) {
    if heap.len() < max_results {
        heap.push(candidate);
    } else if let Some(worst) = heap.peek() {
        if candidate < *worst {
            let _ = heap.pop();
            heap.push(candidate);
        }
    }
}

fn scan_disk_token_postings(
    tree: &BTree,
    token: &str,
    shadowed_ids: &HashSet<u64>,
    mut visit: impl FnMut(EntityId, u32, u32),
) -> Result<u64, StoreError> {
    let (start, end) = encode_posting_range(token);
    let expected_key_len = start.len() + 8;
    let mut cursor = tree.cursor_seek_frozen(&start).map_err(btree_io_err)?;
    let mut live_count: u64 = 0;
    while let Some(step) = cursor
        .visit_next_borrowed(FTS_VALUE_READ_LIMIT, |key, val| {
            if key >= end.as_slice() {
                return Ok(false);
            }
            if key.len() != expected_key_len || !key.starts_with(&start) {
                return Err(StoreError::Serialization(
                    "persisted FTS posting key failed prefix/length invariant".into(),
                ));
            }
            let id_raw = u64::from_be_bytes(
                key[start.len()..]
                    .try_into()
                    .expect("invariant: 8-byte entity_id suffix"),
            );
            if shadowed_ids.contains(&id_raw) {
                return Ok(true);
            }
            let val_bytes = borrowed_leaf_bytes(&val)?;
            let (doc_len, tf) = decode_posting_value(val_bytes)?;
            live_count += 1;
            visit(EntityId::new(id_raw), doc_len, tf);
            Ok(true)
        })
        .map_err(btree_io_err)?
    {
        if !step? {
            break;
        }
    }
    Ok(live_count)
}

pub(crate) fn search_fts_btree_with_overlay(
    tree: &BTree,
    overlay: &CollectionOverlaySnapshot,
    collection: &str,
    query_tokens: &[String],
    max_results: usize,
) -> Result<Vec<ContextSearchHit>, StoreError> {
    if query_tokens.is_empty() {
        return Ok(Vec::new());
    }
    assert_eq!(
        overlay.postings_by_token.len(),
        query_tokens.len(),
        "invariant: overlay postings slice must align with query_tokens"
    );
    let max_results = max_results.max(1);
    let (disk_doc_count, disk_total_tokens) = match tree
        .get_with_budget(&[KEY_PREFIX_STATS], FTS_VALUE_READ_LIMIT)
        .map_err(btree_io_err)?
    {
        Some(bytes) => decode_stats_value(&bytes)?,
        None => (0, 0),
    };
    let total_docs_raw = disk_doc_count.saturating_add(overlay.ram_doc_count as u64);
    if total_docs_raw == 0 {
        return Ok(Vec::new());
    }
    let est_live_docs = total_docs_raw.saturating_sub(overlay.retired_count as u64);
    let effective_doc_count = est_live_docs.max(1) as f32;
    let avg_doc_len = ((disk_total_tokens.saturating_add(overlay.ram_total_doc_tokens)) as f32
        / total_docs_raw.max(1) as f32)
        .max(1.0);

    if query_tokens.len() == 1 {
        let token = &query_tokens[0];
        let ram_postings = &overlay.postings_by_token[0];
        let disk_df = if disk_doc_count > 0 {
            match tree
                .get_with_budget(&encode_df_key(token), FTS_VALUE_READ_LIMIT)
                .map_err(btree_io_err)?
            {
                Some(bytes) => decode_df_value(&bytes)?,
                None => 0,
            }
        } else {
            0
        };
        if disk_df == 0 && ram_postings.is_empty() {
            return Ok(Vec::new());
        }
        let mut heap: BinaryHeap<RankedTfCandidate> =
            BinaryHeap::with_capacity(max_results.saturating_add(1).min(4096));
        let live_disk_df = if disk_df > 0 {
            scan_disk_token_postings(
                tree,
                token,
                &overlay.shadowed_ids,
                |entity_id, doc_len, tf| {
                    let tf_component = bm25_tf_component(tf, doc_len, avg_doc_len);
                    push_bounded_candidate(
                        &mut heap,
                        RankedTfCandidate {
                            entity_id,
                            tf_component,
                        },
                        max_results,
                    );
                },
            )?
        } else {
            0
        };
        for &(entity_id, doc_len, tf) in ram_postings {
            let tf_component = bm25_tf_component(tf, doc_len, avg_doc_len);
            push_bounded_candidate(
                &mut heap,
                RankedTfCandidate {
                    entity_id,
                    tf_component,
                },
                max_results,
            );
        }
        let effective_df = live_disk_df.saturating_add(ram_postings.len() as u64);
        if effective_df == 0 {
            return Ok(Vec::new());
        }
        let idf = bm25_idf(effective_doc_count, effective_df as f32);
        let mut hits: Vec<ContextSearchHit> = heap
            .into_sorted_vec()
            .into_iter()
            .map(|winner| ContextSearchHit {
                entity_id: winner.entity_id,
                collection: collection.to_string(),
                score: idf * winner.tf_component,
                matched_tokens: 1,
                total_tokens: 1,
            })
            .collect();
        hits.sort_unstable_by(|a, b| {
            b.score
                .total_cmp(&a.score)
                .then_with(|| a.entity_id.raw().cmp(&b.entity_id.raw()))
        });
        return Ok(hits);
    }

    let mut scored: HashMap<u64, (f32, usize)> = HashMap::new();
    let no_shadows = overlay.shadowed_ids.is_empty();
    let mut term_hits: Vec<(u64, f32)> = Vec::new();
    for (idx, token) in query_tokens.iter().enumerate() {
        let ram_postings = &overlay.postings_by_token[idx];
        let disk_df = if disk_doc_count > 0 {
            match tree
                .get_with_budget(&encode_df_key(token), FTS_VALUE_READ_LIMIT)
                .map_err(btree_io_err)?
            {
                Some(bytes) => decode_df_value(&bytes)?,
                None => 0,
            }
        } else {
            0
        };
        if disk_df == 0 && ram_postings.is_empty() {
            continue;
        }
        if no_shadows {
            let effective_df = disk_df.saturating_add(ram_postings.len() as u64);
            let idf = bm25_idf(effective_doc_count, effective_df as f32);
            if disk_df > 0 {
                let _ = scan_disk_token_postings(
                    tree,
                    token,
                    &overlay.shadowed_ids,
                    |entity_id, doc_len, tf| {
                        let term_score = idf * bm25_tf_component(tf, doc_len, avg_doc_len);
                        let entry = scored.entry(entity_id.raw()).or_insert((0.0, 0));
                        entry.0 += term_score;
                        entry.1 += 1;
                    },
                )?;
            }
            for &(entity_id, doc_len, tf) in ram_postings {
                let term_score = idf * bm25_tf_component(tf, doc_len, avg_doc_len);
                let entry = scored.entry(entity_id.raw()).or_insert((0.0, 0));
                entry.0 += term_score;
                entry.1 += 1;
            }
        } else {
            term_hits.clear();
            if disk_df > 0 {
                let _ = scan_disk_token_postings(
                    tree,
                    token,
                    &overlay.shadowed_ids,
                    |entity_id, doc_len, tf| {
                        let tf_comp = bm25_tf_component(tf, doc_len, avg_doc_len);
                        term_hits.push((entity_id.raw(), tf_comp));
                    },
                )?;
            }
            let effective_df = (term_hits.len() as u64).saturating_add(ram_postings.len() as u64);
            if effective_df == 0 {
                continue;
            }
            let idf = bm25_idf(effective_doc_count, effective_df as f32);
            for &(id_raw, tf_comp) in &term_hits {
                let entry = scored.entry(id_raw).or_insert((0.0, 0));
                entry.0 += idf * tf_comp;
                entry.1 += 1;
            }
            for &(entity_id, doc_len, tf) in ram_postings {
                let term_score = idf * bm25_tf_component(tf, doc_len, avg_doc_len);
                let entry = scored.entry(entity_id.raw()).or_insert((0.0, 0));
                entry.0 += term_score;
                entry.1 += 1;
            }
        }
    }

    if scored.is_empty() {
        return Ok(Vec::new());
    }
    let mut ranked: Vec<(u64, f32, usize)> = scored
        .into_iter()
        .map(|(id_raw, (score, matched))| (id_raw, score, matched))
        .collect();
    let cmp = |a: &(u64, f32, usize), b: &(u64, f32, usize)| {
        b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0))
    };
    if ranked.len() > max_results {
        ranked.select_nth_unstable_by(max_results, cmp);
        ranked.truncate(max_results);
    }
    ranked.sort_unstable_by(cmp);
    let total_tokens = query_tokens.len();
    Ok(ranked
        .into_iter()
        .map(|(id_raw, score, matched_tokens)| ContextSearchHit {
            entity_id: EntityId::new(id_raw),
            collection: collection.to_string(),
            score,
            matched_tokens,
            total_tokens,
        })
        .collect())
}

impl UnifiedStore {
    pub(crate) fn current_fts_identity(&self, collection: &str) -> Option<SecondaryIndexIdentity> {
        let collection = Self::canonical_collection(collection);
        let ctx = self.context_index();
        if !ctx.is_collection_enabled(collection) {
            return None;
        }
        let fields = ctx.collection_fields(collection);
        let schema = self
            .get_collection(collection)
            .and_then(|manager| manager.column_schema());
        Some(fts_identity(
            fields.as_deref(),
            schema.as_deref().map(Vec::as_slice),
        ))
    }

    pub(crate) fn sync_fts_secondary_index(&self, collection: &str) -> Result<(), StoreError> {
        if self.config.resident_memory_bytes_max.is_none()
            || (self.commit.is_none() && !self.is_read_only())
        {
            return Ok(());
        }
        let collection = Self::canonical_collection(collection);
        let ctx = self.context_index();
        if !ctx.is_collection_enabled(collection) {
            if self.has_secondary_index_spec(collection, NAME) {
                self.unregister_secondary_index(collection, NAME);
            }
            ctx.set_collection_disk_backed(collection, false);
            return Ok(());
        }
        let Some(manager) = self.get_collection(collection) else {
            return Ok(());
        };
        let fields = ctx.collection_fields(collection);
        let schema = manager.column_schema();
        let identity = fts_identity(fields.as_deref(), schema.as_deref().map(Vec::as_slice));
        let already_registered = self
            .secondary_index_specs
            .read()
            .get(collection)
            .and_then(|specs| specs.get(NAME))
            .is_some_and(|spec| spec.identity == identity);
        if !already_registered {
            self.register_optional_secondary_index(
                collection,
                NAME,
                identity,
                Arc::new(FtsTokenProjector::new(fields, schema)),
            )?;
        }
        Ok(())
    }

    pub(crate) fn sync_all_fts_secondary_indices(&self) -> Result<(), StoreError> {
        if self.config.resident_memory_bytes_max.is_none()
            || (self.commit.is_none() && !self.is_read_only())
        {
            return Ok(());
        }
        let enabled = self.context_index().enabled_collections();
        for collection in enabled {
            self.sync_fts_secondary_index(&collection)?;
        }
        Ok(())
    }

    #[doc(hidden)]
    pub fn has_published_fts_index(&self, collection: &str) -> bool {
        let collection = Self::canonical_collection(collection);
        let Some(identity) = self.current_fts_identity(collection) else {
            return false;
        };
        self.secondary_index_unfenced(collection, NAME, &identity)
            .is_some()
    }

    #[doc(hidden)]
    pub fn verify_persisted_fts_index(
        &self,
        collection: &str,
    ) -> Result<Option<String>, StoreError> {
        let collection = Self::canonical_collection(collection);
        self.verify_persisted_secondary_index(collection, NAME, usize::MAX)
    }

    // Atomically snapshots the published FTS B-tree and the in-memory delta overlay under
    // a shared `key_indices` read guard so a concurrent checkpoint publication cannot
    // clear overlay entries between obtaining the B-tree handle and reading the overlay.
    pub(crate) fn fts_index_snapshot(
        &self,
        collection: &str,
        query_tokens: &[String],
    ) -> Option<(Arc<BTree>, CollectionOverlaySnapshot)> {
        let collection = Self::canonical_collection(collection);
        let identity = self.current_fts_identity(collection)?;
        let trees = self.btree_indices.read();
        let data = trees.get(collection)?;
        let keys = self.key_indices.read();
        let generation = keys.get(collection)?;
        if !std::ptr::eq(generation.source.as_ptr(), Arc::as_ptr(data)) {
            return None;
        }
        let published = generation.secondary.get(NAME)?;
        if published.identity != identity {
            return None;
        }
        let tree = Arc::clone(&published.tree);
        let overlay = self
            .context_index()
            .snapshot_collection_overlay(collection, query_tokens);
        Some((tree, overlay))
    }

    pub(super) fn retire_fts_overlays_after_publish(
        &self,
        collections: &HashMap<String, Arc<SegmentManager>>,
        published_keys: &HashMap<String, PublishedKeyIndex>,
        versions: &HashMap<String, CheckpointVersion>,
        deferred_for_readers: &[String],
    ) {
        let ctx = self.context_index();
        let enabled = ctx.enabled_collections();
        if enabled.is_empty() {
            return;
        }
        let deferred_set: HashSet<&str> = deferred_for_readers.iter().map(String::as_str).collect();
        let mut all_deferred_ids: HashSet<EntityId> = HashSet::new();
        let mut any_collection_fully_deferred = !deferred_set.is_empty();

        for collection in &enabled {
            if deferred_set.contains(collection.as_str()) {
                continue;
            }
            let fields = ctx.collection_fields(collection);
            let schema = collections
                .get(collection)
                .and_then(|manager| manager.column_schema());
            let expected_identity =
                fts_identity(fields.as_deref(), schema.as_deref().map(Vec::as_slice));
            let published_matches = published_keys
                .get(collection)
                .and_then(|gen| gen.secondary.get(NAME))
                .is_some_and(|idx| idx.identity == expected_identity);
            if !published_matches {
                any_collection_fully_deferred = true;
                continue;
            }
            let version = versions.get(collection);
            if version.is_some_and(|v| v.publication_deferral.is_some()) {
                any_collection_fully_deferred = true;
                continue;
            }
            match version {
                Some(v) if v.has_unprojected_rows => match v.deferred_rows.as_deref() {
                    Some(ids) => {
                        let manager = collections.get(collection);
                        let snapshot_manager = self.snapshot_manager.get();
                        let keep: HashSet<EntityId> = ids
                            .iter()
                            .copied()
                            .filter(|id| {
                                if v.pending_vault.contains(id) {
                                    return true;
                                }
                                let (Some(manager), Some(sm)) = (manager, snapshot_manager) else {
                                    return true;
                                };
                                // Only active uncommitted inserts were omitted from the published
                                // FTS tree and may still become visible; aborted inserts are
                                // permanently invisible and normalized-xmax rows were published.
                                manager
                                    .get_with(*id, |entity| {
                                        entity.xmin != 0
                                            && v.excluded_xids.contains(&entity.xmin)
                                            && !sm.is_aborted(entity.xmin)
                                    })
                                    .unwrap_or(false)
                            })
                            .collect();
                        if keep.is_empty() {
                            ctx.retire_collection_overlay(collection, None);
                        } else {
                            all_deferred_ids.extend(keep.iter().copied());
                            ctx.retire_collection_overlay(collection, Some(&keep));
                        }
                    }
                    None => {
                        any_collection_fully_deferred = true;
                    }
                },
                _ => {
                    ctx.retire_collection_overlay(collection, None);
                }
            }
        }

        if !any_collection_fully_deferred {
            if all_deferred_ids.is_empty() {
                ctx.prune_overlay_retired(None);
            } else {
                ctx.prune_overlay_retired(Some(&all_deferred_ids));
            }
        }
    }
}

#[cfg(test)]
mod context_index_fts_tests {
    use super::*;
    use crate::storage::compact::scrub_paged;
    use crate::{RedDBOptions, RedDBRuntime, StorageDeployPreset};
    use reddb_engine::storage::entity::{EntityData, EntityKind, RowData};
    use reddb_types::Value;

    fn disk_config() -> UnifiedStoreConfig {
        UnifiedStoreConfig {
            page_cache_slots: Some(128),
            resident_memory_bytes_max: Some(8 * 1024 * 1024),
            ..UnifiedStoreConfig::default()
        }
    }

    fn make_named_row(id: u64, table: &str, body: &str) -> UnifiedEntity {
        let mut named = HashMap::new();
        named.insert("id".to_string(), Value::Integer(id as i64));
        named.insert("body".to_string(), Value::text(body));
        UnifiedEntity::new(
            EntityId::new(id),
            EntityKind::TableRow {
                table: Arc::from(table),
                row_id: id,
            },
            EntityData::Row(RowData {
                named: Some(Box::new(named)),
                ..Default::default()
            }),
        )
    }

    #[test]
    fn fts_posting_run_spills_and_df_sink_spills_verify_cleanly() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("fts_spill.rdb");
        let store = UnifiedStore::open_with_config(&path, disk_config()).expect("open store");
        let pager = Arc::clone(store.pager.as_ref().expect("pager"));
        let projector = FtsTokenProjector::new(Some(Arc::from(["body".to_string()])), None);

        let data_tree = UnifiedStore::new_derived_btree(&pager).expect("data tree");
        let fts_tree = UnifiedStore::new_derived_btree(&pager).expect("fts tree");
        let mut run = FtsPostingRun::default();

        // Force both FtsPostingRun spill and DfSink spill using a tiny run_bytes budget.
        let tiny_budget = 8 * 1024;
        for id in 1..=600u64 {
            let body = format!(
                "shared_term group_{} unique_tok_{id} extra_vocab_a_{id} extra_vocab_b_{id}",
                id % 17
            );
            let entity = make_named_row(id, "docs", &body);
            let encoded =
                UnifiedStore::serialize_entity_record(&entity, None, store.format_version());
            data_tree
                .insert(&id.raw_bytes_be_test(), &encoded)
                .expect("insert data");
            run.push_entity(&entity, &projector, &pager, tiny_budget)
                .expect("push entity");
        }
        assert!(
            !run.spilled.is_empty(),
            "tiny budget must trigger external merge-sort spill"
        );
        run.finish(&store, &pager, &fts_tree, tiny_budget)
            .expect("finish fts run");

        let finding = verify_persisted_fts_index(
            &data_tree,
            &fts_tree,
            &projector,
            store.format_version(),
            usize::MAX,
        )
        .expect("verify");
        assert_eq!(finding, None);

        let overlay = CollectionOverlaySnapshot {
            postings_by_token: vec![Vec::new()],
            ..CollectionOverlaySnapshot::default()
        };
        let hits = search_fts_btree_with_overlay(
            &fts_tree,
            &overlay,
            "docs",
            &["unique_tok_420".to_string()],
            10,
        )
        .expect("search");
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].entity_id, EntityId::new(420));

        let shared_hits = search_fts_btree_with_overlay(
            &fts_tree,
            &overlay,
            "docs",
            &["shared_term".to_string()],
            25,
        )
        .expect("search shared");
        assert_eq!(shared_hits.len(), 25);
    }

    trait RawBytesBeTest {
        fn raw_bytes_be_test(self) -> [u8; 8];
    }

    impl RawBytesBeTest for u64 {
        fn raw_bytes_be_test(self) -> [u8; 8] {
            self.to_be_bytes()
        }
    }

    #[test]
    fn fts_nul_byte_tokens_do_not_collide_or_corrupt_df() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("fts_nul.rdb");
        let store = UnifiedStore::open_with_config(&path, disk_config()).expect("open store");
        let pager = Arc::clone(store.pager.as_ref().expect("pager"));
        let projector = FtsTokenProjector::new(Some(Arc::from(["body".to_string()])), None);
        let data_tree = UnifiedStore::new_derived_btree(&pager).expect("data tree");
        let fts_tree = UnifiedStore::new_derived_btree(&pager).expect("fts tree");
        let mut run = FtsPostingRun::default();

        let e1 = make_named_row(1, "docs", "alpha");
        let e2 = make_named_row(2, "docs", "alpha\0beta");
        let e3 = make_named_row(3, "docs", "alpha");
        for entity in [&e1, &e2, &e3] {
            let encoded =
                UnifiedStore::serialize_entity_record(entity, None, store.format_version());
            data_tree
                .insert(&entity.id.raw().to_be_bytes(), &encoded)
                .expect("insert");
            run.push_entity(entity, &projector, &pager, 64 * 1024)
                .expect("push");
        }
        run.finish(&store, &pager, &fts_tree, 64 * 1024)
            .expect("finish");

        assert_eq!(
            verify_persisted_fts_index(
                &data_tree,
                &fts_tree,
                &projector,
                store.format_version(),
                usize::MAX,
            )
            .expect("verify"),
            None
        );

        let overlay = CollectionOverlaySnapshot {
            postings_by_token: vec![Vec::new()],
            ..CollectionOverlaySnapshot::default()
        };
        let alpha_hits =
            search_fts_btree_with_overlay(&fts_tree, &overlay, "docs", &["alpha".to_string()], 10)
                .expect("search alpha");
        assert_eq!(alpha_hits.len(), 2);
        let nul_hits = search_fts_btree_with_overlay(
            &fts_tree,
            &overlay,
            "docs",
            &["alpha\0beta".to_string()],
            10,
        )
        .expect("search nul");
        assert_eq!(nul_hits.len(), 1);
        assert_eq!(nul_hits[0].entity_id, EntityId::new(2));
    }

    #[test]
    fn fts_delta_plan_applies_insert_update_delete_and_empty_cleanly() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("fts_delta.rdb");
        let store = UnifiedStore::open_with_config(&path, disk_config()).expect("open store");
        store.create_collection("docs").expect("create");
        store
            .context_index()
            .configure_collection("docs", true, &["body".to_string()]);
        for id in 1..=200u64 {
            store
                .insert(
                    "docs",
                    make_named_row(id, "docs", &format!("base term_{id}")),
                )
                .expect("insert");
        }
        store.persist().expect("checkpoint 1");
        assert!(store.has_published_fts_index("docs"));
        assert_eq!(
            store.verify_persisted_fts_index("docs").expect("verify 1"),
            None
        );

        // Incremental checkpoint: insert new row, update existing row in-place (changing doc_len),
        // and delete another row.
        store
            .insert(
                "docs",
                make_named_row(201, "docs", "fresh_delta_token base"),
            )
            .expect("insert 201");
        {
            let manager = store.get_collection("docs").expect("docs");
            let updated_row = make_named_row(10, "docs", "base expanded multi word updated_ten");
            manager.update(updated_row.clone()).expect("update 10");
            store.context_index().index_entity("docs", &updated_row);
        }
        store.delete("docs", EntityId::new(20)).expect("delete 20");
        store.persist().expect("checkpoint 2");

        assert_eq!(
            store.verify_persisted_fts_index("docs").expect("verify 2"),
            None
        );

        // Delete all remaining rows and verify empty persisted FTS tree verifies & scrubs cleanly.
        for id in 1..=201u64 {
            if id != 20 {
                store.delete("docs", EntityId::new(id)).expect("delete all");
            }
        }
        store.persist().expect("checkpoint empty");
        assert_eq!(
            store
                .verify_persisted_fts_index("docs")
                .expect("verify empty"),
            None
        );
        drop(store);

        let report = scrub_paged(&path).expect("scrub");
        assert!(report.trees.findings.is_empty());
        assert!(report.assets_verified);
        assert_eq!(report.unclassified_pages, 0);
    }

    #[test]
    fn legacy_rdb_without_persisted_fts_falls_back_and_publishes_on_next_checkpoint() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("legacy_fts.rdb");
        let open_paged = |p: &Path| {
            let options = RedDBOptions::persistent(p)
                .with_storage_profile(StorageDeployPreset::Embedded.selection())
                .expect("profile")
                .with_bounded_disk_residency(true)
                .with_memory_budget(256 * 1024 * 1024)
                .with_auto_checkpoint(0);
            let mut rt = RedDBRuntime::with_options(options).expect("open");
            rt.stop_background_tasks_for_test();
            rt
        };
        {
            let rt = open_paged(&path);
            rt.exec("CREATE TABLE legacy_docs (id INT PRIMARY KEY, body TEXT) WITH (context_index = true)");
            rt.exec(
                "INSERT INTO legacy_docs (id, body) VALUES \
                 (1, 'ancient nebula star'), \
                 (2, 'quantum pulsar core'), \
                 (3, 'nebula dust cloud')",
            );
            rt.checkpoint().expect("initial checkpoint");
            // Simulate a pre-Wave-4A database file by removing the persisted FTS tree from
            // the catalog without touching the table contract or data tree.
            let store = rt.db().store();
            assert!(store.has_published_fts_index("legacy_docs"));
            store.unregister_secondary_index("legacy_docs", NAME);
            store.flush_paged_registry().expect("flush legacy catalog");
            assert!(!store.has_published_fts_index("legacy_docs"));
        }

        // Reopen cold: must NOT force a checkpoint on open, and SEARCH TEXT falls back cleanly.
        {
            let reopened = open_paged(&path);
            reopened.exec("SET CONFIG runtime.result_cache.enabled = false");
            let store = reopened.db().store();
            assert!(store.context_index().is_collection_enabled("legacy_docs"));
            assert!(!store.has_published_fts_index("legacy_docs"));
            let res = reopened.exec("SEARCH TEXT 'nebula' COLLECTION legacy_docs LIMIT 10");
            assert_eq!(res.result.records.len(), 2);
            assert!(store.context_index().is_collection_hydrated("legacy_docs"));

            // Next checkpoint publishes the persisted FTS tree automatically.
            reopened.checkpoint().expect("publish fts");
            assert!(store.has_published_fts_index("legacy_docs"));
            assert_eq!(
                store
                    .verify_persisted_fts_index("legacy_docs")
                    .expect("verify"),
                None
            );
        }

        // Second reopen serves SEARCH TEXT directly from disk without hydrating RAM ContextIndex.
        let reopened2 = open_paged(&path);
        reopened2.exec("SET CONFIG runtime.result_cache.enabled = false");
        let store = reopened2.db().store();
        assert!(store.has_published_fts_index("legacy_docs"));
        let res = reopened2.exec("SEARCH TEXT 'pulsar' COLLECTION legacy_docs LIMIT 10");
        assert_eq!(res.result.records.len(), 1);
        assert!(!store.context_index().is_collection_hydrated("legacy_docs"));
        assert_eq!(store.context_index().stats().indexed_entities, 0);
    }
}
