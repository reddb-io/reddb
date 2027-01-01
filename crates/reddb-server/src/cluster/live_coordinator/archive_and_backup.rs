use super::*;

impl LiveClusterCoordinator {
    pub fn archive_shards_root(&self) -> PathBuf {
        if let Ok(rt) = self.runtime_ref() {
            if let Some(data_path) = rt.db().options().data_path.as_ref() {
                if let Some(parent) = data_path.parent() {
                    return parent.join("archive_shards");
                }
            }
        }
        reddb_file::host::temp_dir().join(format!(
            "reddb-archive-shards-{}-{}",
            std::process::id(),
            sanitize_archive_segment(&self.config.node_id, "node_id")
                .unwrap_or_else(|_| "node".to_string())
        ))
    }
    pub fn archive_shard_file_path(
        &self,
        collection: &str,
        range_id: u64,
        archive_id: &str,
        shard_index: u32,
    ) -> Result<PathBuf, String> {
        let coll = sanitize_archive_segment(collection, "collection")?;
        let aid = sanitize_archive_segment(archive_id, "archive_id")?;
        Ok(self
            .archive_shards_root()
            .join(coll)
            .join(format!("range_{range_id}"))
            .join(aid)
            .join(format!("shard_{shard_index}.rds")))
    }
    pub fn list_range_archives(
        &self,
        filter_collection: Option<&str>,
    ) -> Vec<WireRangeArchiveManifest> {
        self.sync_from_supervisor_log();
        self.range_archives
            .read()
            .values()
            .filter(|m| filter_collection.is_none_or(|c| c.is_empty() || m.collection == c))
            .cloned()
            .collect()
    }
    pub fn handle_store_archive_shard(
        &self,
        req: ClusterArchiveShardStoreRequest,
    ) -> ClusterArchiveShardStoreReply {
        let decoded = match ErasureShard::decode_file(&req.shard_file_bytes) {
            Ok(s) => s,
            Err(err) => {
                return ClusterArchiveShardStoreReply {
                    ok: false,
                    bytes_written: 0,
                    local_path: String::new(),
                    error: format!("invalid erasure shard payload: {err}"),
                };
            }
        };
        if !decoded.verify_shard_crc() {
            return ClusterArchiveShardStoreReply {
                ok: false,
                bytes_written: 0,
                local_path: String::new(),
                error: "erasure shard failed CRC32 verification on write".to_string(),
            };
        }
        let path = match self.archive_shard_file_path(
            &req.collection,
            req.range_id,
            &req.archive_id,
            req.shard_index,
        ) {
            Ok(p) => p,
            Err(err) => {
                return ClusterArchiveShardStoreReply {
                    ok: false,
                    bytes_written: 0,
                    local_path: String::new(),
                    error: err,
                };
            }
        };
        match write_file_atomic(&path, &req.shard_file_bytes) {
            Ok(written) => ClusterArchiveShardStoreReply {
                ok: true,
                bytes_written: written,
                local_path: path.to_string_lossy().into_owned(),
                error: String::new(),
            },
            Err(err) => ClusterArchiveShardStoreReply {
                ok: false,
                bytes_written: 0,
                local_path: String::new(),
                error: err,
            },
        }
    }
    pub fn handle_fetch_archive_shard(
        &self,
        req: ClusterArchiveShardFetchRequest,
    ) -> ClusterArchiveShardFetchReply {
        let path = match self.archive_shard_file_path(
            &req.collection,
            req.range_id,
            &req.archive_id,
            req.shard_index,
        ) {
            Ok(p) => p,
            Err(err) => {
                return ClusterArchiveShardFetchReply {
                    ok: false,
                    found: false,
                    shard_file_bytes: Vec::new(),
                    error: err,
                };
            }
        };
        match std::fs::read(&path) {
            Ok(bytes) => ClusterArchiveShardFetchReply {
                ok: true,
                found: true,
                shard_file_bytes: bytes,
                error: String::new(),
            },
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                ClusterArchiveShardFetchReply {
                    ok: true,
                    found: false,
                    shard_file_bytes: Vec::new(),
                    error: String::new(),
                }
            }
            Err(err) => ClusterArchiveShardFetchReply {
                ok: false,
                found: false,
                shard_file_bytes: Vec::new(),
                error: format!("read archive shard {}: {err}", path.display()),
            },
        }
    }
    pub fn handle_delete_archive_shard(
        &self,
        req: ClusterArchiveShardDeleteRequest,
    ) -> ClusterArchiveShardDeleteReply {
        let path = match self.archive_shard_file_path(
            &req.collection,
            req.range_id,
            &req.archive_id,
            req.shard_index,
        ) {
            Ok(p) => p,
            Err(err) => {
                return ClusterArchiveShardDeleteReply {
                    ok: false,
                    deleted: false,
                    error: err,
                };
            }
        };
        match std::fs::remove_file(&path) {
            Ok(()) => ClusterArchiveShardDeleteReply {
                ok: true,
                deleted: true,
                error: String::new(),
            },
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                ClusterArchiveShardDeleteReply {
                    ok: true,
                    deleted: false,
                    error: String::new(),
                }
            }
            Err(err) => ClusterArchiveShardDeleteReply {
                ok: false,
                deleted: false,
                error: format!("delete archive shard {}: {err}", path.display()),
            },
        }
    }
    pub fn handle_export_range_archive(
        &self,
        req: ClusterExportRangeArchiveRequest,
    ) -> ClusterExportRangeArchiveReply {
        self.sync_from_supervisor_log();
        let coll_id = match CollectionId::new(&req.collection) {
            Ok(id) => id,
            Err(err) => {
                return ClusterExportRangeArchiveReply {
                    ok: false,
                    error: err.to_string(),
                    ..Default::default()
                };
            }
        };
        let range = match self
            .catalog
            .read()
            .range(&coll_id, RangeId::new(req.range_id))
            .cloned()
        {
            Some(r) => r,
            None => {
                return ClusterExportRangeArchiveReply {
                    ok: false,
                    error: format!(
                        "range {}/{} not found in catalog",
                        req.collection, req.range_id
                    ),
                    ..Default::default()
                };
            }
        };
        if range.role_of(&self.local_identity) == RangeRole::NoCopy {
            return ClusterExportRangeArchiveReply {
                ok: false,
                error: format!(
                    "node `{}` holds no copy of {}/{}",
                    self.config.node_id, req.collection, req.range_id
                ),
                ..Default::default()
            };
        }
        let runtime = match self.runtime_ref() {
            Ok(rt) => rt,
            Err(err) => {
                return ClusterExportRangeArchiveReply {
                    ok: false,
                    error: err.to_string(),
                    ..Default::default()
                };
            }
        };
        let wire_cur = WireRangeOwnership::from_range(&range);
        let ddl_sql = self
            .known_ddl_sqls
            .read()
            .get(&req.collection)
            .map(|(sql, _)| sql.clone())
            .unwrap_or_default();
        let cur_epoch = range.epoch().value();
        let range_lock = self.range_write_lock(&req.collection, req.range_id);
        let (wm_term, wm_lsn, records) = {
            let _lock = range_lock.lock();
            let mirror = self.range_mirror_state(&req.collection, req.range_id);
            let state = mirror.state.lock();
            if !matches!(state.snapshot, SnapshotInstall::Idle)
                || self.range_install_incomplete(&req.collection, req.range_id)
            {
                return ClusterExportRangeArchiveReply {
                    error: "snapshot incomplete for range archive".into(),
                    ..Default::default()
                };
            }
            let (local_term, local_lsn) = self
                .range_watermarks
                .read()
                .get(&(req.collection.clone(), req.range_id))
                .map(|&(t, l, _)| (t, l))
                .unwrap_or((self.supervisor.current_term().max(1), 0));
            let term = local_term.max(self.supervisor.current_term()).max(1);
            let records = match self.snapshot_rows(&runtime.db().store(), &wire_cur, term) {
                Ok(records) => records,
                Err(err) => {
                    return ClusterExportRangeArchiveReply {
                        error: err.to_string(),
                        ..Default::default()
                    };
                }
            };
            (term, local_lsn, records)
        };
        let records_count = records.len() as u64;
        let fragments = encode_change_record_fragments(&records);
        let raw_bytes = frame_change_record_fragments(
            records.len() as u32,
            &[fragments.as_slice()],
            usize::MAX,
        );
        let raw_crc32 = crc32fast::hash(&raw_bytes);
        let compressed_payload = match zstd::stream::encode_all(raw_bytes.as_slice(), 3) {
            Ok(c) => c,
            Err(err) => {
                return ClusterExportRangeArchiveReply {
                    ok: false,
                    error: format!("zstd compress range archive failed: {err}"),
                    ..Default::default()
                };
            }
        };
        ClusterExportRangeArchiveReply {
            ok: true,
            records_count,
            watermark_term: wm_term,
            watermark_lsn: wm_lsn,
            ownership_epoch: cur_epoch,
            raw_crc32,
            raw_bytes_len: raw_bytes.len() as u64,
            compressed_payload,
            shard_column: self.shard_column_for(&req.collection),
            ddl_sql,
            error: String::new(),
        }
    }
    pub(crate) async fn fetch_authoritative_range_archive(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
    ) -> RedDBResult<ClusterExportRangeArchiveReply> {
        self.sync_from_supervisor_log();
        let coll_id = CollectionId::new(collection)
            .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
        let range = self
            .catalog
            .read()
            .range(&coll_id, RangeId::new(range_id))
            .cloned()
            .ok_or_else(|| {
                RedDBError::InvalidOperation(format!(
                    "range {collection}/{range_id} not found in cluster catalog"
                ))
            })?;
        let owner_id = node_id_from_identity(range.owner());
        let mut sources = vec![owner_id];
        for rep in range.hot_mirror_replicas() {
            let rid = node_id_from_identity(rep);
            if !sources.contains(&rid) {
                sources.push(rid);
            }
        }
        let mut last_err = String::new();
        for src_id in sources {
            let req = ClusterExportRangeArchiveRequest {
                collection: collection.to_string(),
                range_id,
            };
            if src_id == self.config.node_id {
                let reply = self.handle_export_range_archive(req);
                if reply.ok {
                    return Ok(reply);
                }
                last_err = reply.error;
                continue;
            }
            if let Some(peer) = self.peer_info(&src_id) {
                match self
                    .supervisor
                    .send_export_range_archive_rpc(
                        &peer.grpc_addr,
                        req,
                        Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS * 2),
                    )
                    .await
                {
                    Ok(reply) if reply.ok => return Ok(reply),
                    Ok(reply) => last_err = reply.error,
                    Err(err) => last_err = err,
                }
            }
        }
        Err(RedDBError::Internal(format!(
            "failed to export range archive {collection}/{range_id}: {last_err}"
        )))
    }
    pub async fn seal_range_to_erasure_archive(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        data_shards: u8,
        parity_shards: u8,
        archive_id: Option<String>,
    ) -> RedDBResult<WireRangeArchiveManifest> {
        let total_shards = usize::from(data_shards) + usize::from(parity_shards);
        if data_shards == 0 || parity_shards == 0 || total_shards > 255 {
            return Err(RedDBError::InvalidOperation(format!(
                "invalid Reed-Solomon scheme {data_shards}+{parity_shards}"
            )));
        }
        let exported = self
            .fetch_authoritative_range_archive(collection, range_id)
            .await?;
        let created_at_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let archive_id = archive_id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("ec-{collection}-r{range_id}-{created_at_ms}"));
        sanitize_archive_segment(&archive_id, "archive_id")
            .map_err(RedDBError::InvalidOperation)?;
        let live_remote = self.supervisor.recently_seen_peers(Duration::from_millis(
            self.config.failover_unreachable_ms.max(1_500),
        ));
        let mut data_nodes: Vec<ClusterPeerInfo> = self
            .peers
            .read()
            .values()
            .filter(|p| !p.is_witness)
            .cloned()
            .collect();
        data_nodes.sort_unstable_by(|a, b| a.node_id.cmp(&b.node_id));
        let mut healthy: Vec<ClusterPeerInfo> = data_nodes
            .iter()
            .filter(|p| p.node_id == self.config.node_id || live_remote.contains(&p.node_id))
            .cloned()
            .collect();
        if healthy.len() < total_shards {
            healthy = data_nodes;
        }
        if healthy.len() < total_shards {
            return Err(RedDBError::InvalidOperation(format!(
                "erasure coding {data_shards}+{parity_shards} requires {total_shards} distinct data nodes, only {} available",
                healthy.len()
            )));
        }
        let target_peers: Vec<ClusterPeerInfo> = healthy.into_iter().take(total_shards).collect();
        let compressed_len = exported.compressed_payload.len() as u64;
        let compressed_crc32 = crc32fast::hash(&exported.compressed_payload);
        let shards = encode_erasure_shards(
            &archive_id,
            &exported.compressed_payload,
            data_shards,
            parity_shards,
        )
        .map_err(|err| RedDBError::Internal(err.to_string()))?;
        let total_erasure_bytes: u64 = shards.iter().map(|s| s.bytes.len() as u64).sum();
        let shard_nodes: Vec<String> = target_peers.iter().map(|p| p.node_id.clone()).collect();
        let mut set = JoinSet::new();
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS * 2);
        for (shard, peer) in shards.into_iter().zip(target_peers) {
            let coord = Arc::clone(self);
            let coll = collection.to_string();
            let aid = archive_id.clone();
            let shard_idx = u32::from(shard.shard_index);
            let file_bytes = shard
                .encode_file()
                .map_err(|err| RedDBError::Internal(err.to_string()))?;
            set.spawn(async move {
                let req = ClusterArchiveShardStoreRequest {
                    collection: coll,
                    range_id,
                    archive_id: aid,
                    shard_index: shard_idx,
                    shard_file_bytes: file_bytes,
                };
                if peer.node_id == coord.config.node_id {
                    let reply = coord.handle_store_archive_shard(req);
                    if reply.ok {
                        Ok::<(), String>(())
                    } else {
                        Err(format!("local store shard {shard_idx}: {}", reply.error))
                    }
                } else {
                    let reply = coord
                        .supervisor
                        .send_store_archive_shard_rpc(&peer.grpc_addr, req, timeout)
                        .await
                        .map_err(|e| {
                            format!("rpc store shard {shard_idx} on {}: {e}", peer.node_id)
                        })?;
                    if reply.ok {
                        Ok(())
                    } else {
                        Err(format!(
                            "peer {} rejected shard {shard_idx}: {}",
                            peer.node_id, reply.error
                        ))
                    }
                }
            });
        }
        while let Some(joined) = set.join_next().await {
            joined
                .map_err(|e| RedDBError::Internal(e.to_string()))?
                .map_err(RedDBError::Internal)?;
        }
        let manifest = WireRangeArchiveManifest {
            archive_id,
            collection: collection.to_string(),
            range_id,
            shard_column: exported.shard_column,
            ddl_sql: exported.ddl_sql,
            records_count: exported.records_count,
            watermark_term: exported.watermark_term,
            watermark_lsn: exported.watermark_lsn,
            ownership_epoch: exported.ownership_epoch,
            raw_bytes_len: exported.raw_bytes_len,
            raw_crc32: exported.raw_crc32,
            compressed_bytes_len: compressed_len,
            compressed_crc32,
            data_shards,
            parity_shards,
            shard_nodes,
            total_erasure_bytes,
            created_at_ms,
        };
        let event = ClusterCatalogEvent::RegisterArchive {
            manifest: manifest.clone(),
        };
        let payload =
            serde_json::to_vec(&event).map_err(|e| RedDBError::Internal(e.to_string()))?;
        let reply = self
            .supervisor
            .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
            .await
            .map_err(RedDBError::Internal)?;
        if !reply.committed {
            return Err(RedDBError::Internal(format!(
                "cluster failed to commit RegisterArchive manifest: {}",
                reply.error
            )));
        }
        self.apply_catalog_event(event);
        Ok(manifest)
    }
    pub fn seal_range_to_erasure_archive_blocking(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        data_shards: u8,
        parity_shards: u8,
        archive_id: Option<String>,
    ) -> RedDBResult<WireRangeArchiveManifest> {
        self.block_on_cluster(self.seal_range_to_erasure_archive(
            collection,
            range_id,
            data_shards,
            parity_shards,
            archive_id,
        ))?
    }
    pub async fn backup_range_to_file(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        backup_path: &Path,
        archive_id: Option<String>,
    ) -> RedDBResult<RangeFileBackupOutcome> {
        if backup_path.as_os_str().is_empty() {
            return Err(RedDBError::InvalidOperation(
                "backup path must not be empty".to_string(),
            ));
        }
        let exported = self
            .fetch_authoritative_range_archive(collection, range_id)
            .await?;
        let created_at_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let archive_id = archive_id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| format!("file-{collection}-r{range_id}-{created_at_ms}"));
        let compressed_crc32 = crc32fast::hash(&exported.compressed_payload);
        let compressed_bytes_len = exported.compressed_payload.len() as u64;
        let header = PhysicalRangeBackupHeader {
            archive_id: archive_id.clone(),
            collection: collection.to_string(),
            range_id,
            shard_column: exported.shard_column,
            ddl_sql: exported.ddl_sql,
            records_count: exported.records_count,
            watermark_term: exported.watermark_term,
            watermark_lsn: exported.watermark_lsn,
            ownership_epoch: exported.ownership_epoch,
            raw_bytes_len: exported.raw_bytes_len,
            raw_crc32: exported.raw_crc32,
            compressed_crc32,
            created_at_ms,
        };
        let header_json =
            serde_json::to_vec(&header).map_err(|e| RedDBError::Internal(e.to_string()))?;
        let mut envelope = Vec::with_capacity(
            RANGE_BACKUP_MAGIC.len()
                + 1
                + 4
                + header_json.len()
                + 8
                + exported.compressed_payload.len(),
        );
        envelope.extend_from_slice(&RANGE_BACKUP_MAGIC);
        envelope.push(RANGE_BACKUP_VERSION);
        envelope.extend_from_slice(&(header_json.len() as u32).to_le_bytes());
        envelope.extend_from_slice(&header_json);
        envelope.extend_from_slice(&compressed_bytes_len.to_le_bytes());
        envelope.extend_from_slice(&exported.compressed_payload);
        write_file_atomic(backup_path, &envelope).map_err(RedDBError::Internal)?;
        Ok(RangeFileBackupOutcome {
            archive_id,
            collection: collection.to_string(),
            range_id,
            path: backup_path.to_string_lossy().into_owned(),
            records_count: exported.records_count,
            watermark_term: exported.watermark_term,
            watermark_lsn: exported.watermark_lsn,
            ownership_epoch: exported.ownership_epoch,
            raw_bytes_len: exported.raw_bytes_len,
            compressed_bytes_len,
            raw_crc32: exported.raw_crc32,
            compressed_crc32,
        })
    }
    pub fn backup_range_to_file_blocking(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        backup_path: &Path,
        archive_id: Option<String>,
    ) -> RedDBResult<RangeFileBackupOutcome> {
        self.block_on_cluster(self.backup_range_to_file(
            collection,
            range_id,
            backup_path,
            archive_id,
        ))?
    }
    pub async fn restore_range_from_erasure_archive(
        self: &Arc<Self>,
        archive_id: &str,
        target_node_id: Option<&str>,
        repair_all_replicas: bool,
        promote_target_as_owner: bool,
        force_with_rpo_evidence: bool,
        operator_reason: Option<&str>,
    ) -> RedDBResult<RangeRestoreOutcome> {
        self.sync_from_supervisor_log();
        let manifest = self
            .range_archives
            .read()
            .get(archive_id)
            .cloned()
            .ok_or_else(|| {
                RedDBError::InvalidOperation(format!(
                    "erasure archive `{archive_id}` not found in cluster catalog"
                ))
            })?;
        let mut set = JoinSet::new();
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        for (idx, node_id) in manifest.shard_nodes.iter().enumerate() {
            let coord = Arc::clone(self);
            let node_id = node_id.clone();
            let coll = manifest.collection.clone();
            let rid = manifest.range_id;
            let aid = manifest.archive_id.clone();
            let shard_idx = idx as u32;
            set.spawn(async move {
                let req = ClusterArchiveShardFetchRequest {
                    collection: coll,
                    range_id: rid,
                    archive_id: aid,
                    shard_index: shard_idx,
                };
                if node_id == coord.config.node_id {
                    let reply = coord.handle_fetch_archive_shard(req);
                    if reply.ok && reply.found {
                        ErasureShard::decode_file(&reply.shard_file_bytes).ok()
                    } else {
                        None
                    }
                } else {
                    let peer = coord.peer_info(&node_id)?;
                    let reply = coord
                        .supervisor
                        .send_fetch_archive_shard_rpc(&peer.grpc_addr, req, timeout)
                        .await
                        .ok()?;
                    if reply.ok && reply.found {
                        ErasureShard::decode_file(&reply.shard_file_bytes).ok()
                    } else {
                        None
                    }
                }
            });
        }
        let mut fetched_shards = Vec::new();
        while let Some(joined) = set.join_next().await {
            if let Ok(Some(shard)) = joined {
                fetched_shards.push(shard);
            }
        }
        let decoded = decode_erasure_shards(
            &fetched_shards,
            manifest.data_shards,
            manifest.parity_shards,
            manifest.compressed_bytes_len,
            manifest.compressed_crc32,
        )
        .map_err(|err| RedDBError::Internal(format!("Reed-Solomon decode failed: {err}")))?;
        let coll_id = CollectionId::new(&manifest.collection)
            .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
        let archived = ArchivedRangeReplica::new(
            coll_id,
            RangeId::new(manifest.range_id),
            manifest.archive_id.clone(),
            decoded.payload,
            manifest.raw_crc32,
            CommitWatermark::new(manifest.watermark_term, manifest.watermark_lsn),
        );
        let restored = archived
            .restore()
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        let ddl_opt = if manifest.ddl_sql.is_empty() {
            None
        } else {
            Some((manifest.ddl_sql.clone(), manifest.shard_column.clone()))
        };
        let mut outcome = self
            .apply_restored_archive_seed(
                &manifest.collection,
                manifest.range_id,
                restored,
                ddl_opt,
                target_node_id,
                repair_all_replicas,
                promote_target_as_owner,
                force_with_rpo_evidence,
                operator_reason,
            )
            .await?;
        outcome.data_shards_used = decoded.data_shards_used;
        outcome.parity_shards_used = decoded.parity_shards_used;
        outcome.corrupt_shards_rejected = decoded.corrupt_shards_rejected;
        Ok(outcome)
    }
    pub fn restore_range_from_erasure_archive_blocking(
        self: &Arc<Self>,
        archive_id: &str,
        target_node_id: Option<&str>,
        repair_all_replicas: bool,
        promote_target_as_owner: bool,
        force_with_rpo_evidence: bool,
        operator_reason: Option<&str>,
    ) -> RedDBResult<RangeRestoreOutcome> {
        self.block_on_cluster(self.restore_range_from_erasure_archive(
            archive_id,
            target_node_id,
            repair_all_replicas,
            promote_target_as_owner,
            force_with_rpo_evidence,
            operator_reason,
        ))?
    }
    pub async fn restore_range_from_file(
        self: &Arc<Self>,
        backup_path: &Path,
        target_node_id: Option<&str>,
        repair_all_replicas: bool,
        promote_target_as_owner: bool,
        force_with_rpo_evidence: bool,
        operator_reason: Option<&str>,
    ) -> RedDBResult<RangeRestoreOutcome> {
        let raw_file = std::fs::read(backup_path).map_err(|err| {
            RedDBError::InvalidOperation(format!(
                "read range backup {}: {err}",
                backup_path.display()
            ))
        })?;
        if raw_file.len() < 17 || raw_file[0..4] != RANGE_BACKUP_MAGIC {
            return Err(RedDBError::InvalidOperation(
                "invalid range backup file magic (expected RDAR)".to_string(),
            ));
        }
        if raw_file[4] != RANGE_BACKUP_VERSION {
            return Err(RedDBError::InvalidOperation(format!(
                "unsupported range backup version {}",
                raw_file[4]
            )));
        }
        let header_len = u32::from_le_bytes(raw_file[5..9].try_into().unwrap()) as usize;
        let header_end = 9 + header_len;
        if raw_file.len() < header_end + 8 {
            return Err(RedDBError::InvalidOperation(
                "range backup file truncated before payload".to_string(),
            ));
        }
        let header: PhysicalRangeBackupHeader = serde_json::from_slice(&raw_file[9..header_end])
            .map_err(|err| RedDBError::InvalidOperation(format!("invalid backup header: {err}")))?;
        let payload_len =
            u64::from_le_bytes(raw_file[header_end..header_end + 8].try_into().unwrap()) as usize;
        let payload_start = header_end + 8;
        if raw_file.len() != payload_start + payload_len {
            return Err(RedDBError::InvalidOperation(
                "range backup payload length mismatch".to_string(),
            ));
        }
        let compressed_payload = raw_file[payload_start..].to_vec();
        let computed_comp_crc = crc32fast::hash(&compressed_payload);
        if computed_comp_crc != header.compressed_crc32 {
            return Err(RedDBError::InvalidOperation(format!(
                "range backup compressed CRC32 mismatch: expected {:#010x}, computed {:#010x}",
                header.compressed_crc32, computed_comp_crc
            )));
        }
        let coll_id = CollectionId::new(&header.collection)
            .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
        let archived = ArchivedRangeReplica::new(
            coll_id,
            RangeId::new(header.range_id),
            header.archive_id,
            compressed_payload,
            header.raw_crc32,
            CommitWatermark::new(header.watermark_term, header.watermark_lsn),
        );
        let restored = archived
            .restore()
            .map_err(|err| RedDBError::Internal(err.to_string()))?;
        let ddl_opt = if header.ddl_sql.is_empty() {
            None
        } else {
            Some((header.ddl_sql, header.shard_column))
        };
        self.apply_restored_archive_seed(
            &header.collection,
            header.range_id,
            restored,
            ddl_opt,
            target_node_id,
            repair_all_replicas,
            promote_target_as_owner,
            force_with_rpo_evidence,
            operator_reason,
        )
        .await
    }
    pub fn restore_range_from_file_blocking(
        self: &Arc<Self>,
        backup_path: &Path,
        target_node_id: Option<&str>,
        repair_all_replicas: bool,
        promote_target_as_owner: bool,
        force_with_rpo_evidence: bool,
        operator_reason: Option<&str>,
    ) -> RedDBResult<RangeRestoreOutcome> {
        self.block_on_cluster(self.restore_range_from_file(
            backup_path,
            target_node_id,
            repair_all_replicas,
            promote_target_as_owner,
            force_with_rpo_evidence,
            operator_reason,
        ))?
    }
    pub async fn backup_cluster_to_dir(
        self: &Arc<Self>,
        backup_dir: &Path,
        backup_id: Option<String>,
    ) -> RedDBResult<crate::cluster::cluster_backup::ClusterBackupOutcome> {
        crate::cluster::cluster_backup::backup_cluster_to_dir(self, backup_dir, backup_id).await
    }
    pub fn backup_cluster_to_dir_blocking(
        self: &Arc<Self>,
        backup_dir: &Path,
        backup_id: Option<String>,
    ) -> RedDBResult<crate::cluster::cluster_backup::ClusterBackupOutcome> {
        self.block_on_cluster(self.backup_cluster_to_dir(backup_dir, backup_id))?
    }
    pub async fn restore_cluster_from_dir(
        self: &Arc<Self>,
        backup_dir: &Path,
        options: crate::cluster::cluster_backup::ClusterRestoreOptions,
    ) -> RedDBResult<crate::cluster::cluster_backup::ClusterRestoreOutcome> {
        crate::cluster::cluster_backup::restore_cluster_from_dir(self, backup_dir, options).await
    }
    pub fn restore_cluster_from_dir_blocking(
        self: &Arc<Self>,
        backup_dir: &Path,
        options: crate::cluster::cluster_backup::ClusterRestoreOptions,
    ) -> RedDBResult<crate::cluster::cluster_backup::ClusterRestoreOutcome> {
        self.block_on_cluster(self.restore_cluster_from_dir(backup_dir, options))?
    }
    pub fn inspect_cluster_backup_dir(
        &self,
        backup_dir: &Path,
    ) -> RedDBResult<crate::cluster::cluster_backup::ClusterBackupInspectOutcome> {
        crate::cluster::cluster_backup::inspect_cluster_backup_dir(backup_dir)
    }
    pub async fn delete_erasure_archive(self: &Arc<Self>, archive_id: &str) -> RedDBResult<usize> {
        self.sync_from_supervisor_log();
        let manifest = self
            .range_archives
            .read()
            .get(archive_id)
            .cloned()
            .ok_or_else(|| {
                RedDBError::InvalidOperation(format!(
                    "erasure archive `{archive_id}` not found in cluster catalog"
                ))
            })?;
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS);
        let mut deleted_count = 0usize;
        for (idx, node_id) in manifest.shard_nodes.iter().enumerate() {
            let req = ClusterArchiveShardDeleteRequest {
                collection: manifest.collection.clone(),
                range_id: manifest.range_id,
                archive_id: manifest.archive_id.clone(),
                shard_index: idx as u32,
            };
            if node_id == &self.config.node_id {
                let reply = self.handle_delete_archive_shard(req);
                if reply.ok && reply.deleted {
                    deleted_count += 1;
                }
            } else if let Some(peer) = self.peer_info(node_id) {
                if let Ok(reply) = self
                    .supervisor
                    .send_delete_archive_shard_rpc(&peer.grpc_addr, req, timeout)
                    .await
                {
                    if reply.ok && reply.deleted {
                        deleted_count += 1;
                    }
                }
            }
        }
        let event = ClusterCatalogEvent::RemoveArchive {
            archive_id: archive_id.to_string(),
        };
        if let Ok(payload) = serde_json::to_vec(&event) {
            if let Ok(reply) = self
                .supervisor
                .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
                .await
            {
                if reply.committed {
                    self.apply_catalog_event(event);
                }
            }
        }
        Ok(deleted_count)
    }
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn apply_restored_archive_seed(
        self: &Arc<Self>,
        collection: &str,
        range_id: u64,
        restored: RestoredArchiveReplica,
        ddl_opt: Option<(String, String)>,
        target_node_id: Option<&str>,
        repair_all_replicas: bool,
        promote_target_as_owner: bool,
        force_with_rpo_evidence: bool,
        operator_reason: Option<&str>,
    ) -> RedDBResult<RangeRestoreOutcome> {
        self.sync_from_supervisor_log();
        let coll_id = CollectionId::new(collection)
            .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
        let range = self
            .catalog
            .read()
            .range(&coll_id, RangeId::new(range_id))
            .cloned()
            .ok_or_else(|| {
                RedDBError::InvalidOperation(format!(
                    "range {collection}/{range_id} not found in cluster catalog"
                ))
            })?;
        let cur_owner_id = node_id_from_identity(range.owner());
        let primary_target_id = target_node_id
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&cur_owner_id)
            .to_string();
        let mut latest_wm = CommitWatermark::new(0, 0);
        if let Some(&(t, l, _)) = self
            .range_watermarks
            .read()
            .get(&(collection.to_string(), range_id))
        {
            latest_wm = CommitWatermark::new(t, l);
        }
        for ((_, c, rid), (t, l)) in self.supervisor.peer_range_watermarks() {
            if c == collection
                && rid == range_id
                && (t > latest_wm.term || (t == latest_wm.term && l > latest_wm.lsn))
            {
                latest_wm = CommitWatermark::new(t, l);
            }
        }
        let restored_wm = restored.covered_watermark();
        let mode = if force_with_rpo_evidence {
            ArchiveRecoveryMode::ForceWithEvidence
        } else {
            ArchiveRecoveryMode::RequireFullWatermark
        };
        let archive_id = restored.archive_id().to_string();
        let mut decoded_records = decode_change_batch_binary(restored.seed_bytes())
            .map_err(|err| RedDBError::Internal(format!("decode restored RDCB seed: {err}")))?;
        let records_restored = decoded_records.len() as u64;
        let mut new_ownership_epoch = range.epoch().value();
        let mut ownership_promoted_to = None;
        let is_zero_rpo;
        let rpo_lsn;
        if promote_target_as_owner {
            let mut catalog_copy = self.catalog.read().clone();
            let new_replicas: Vec<NodeIdentity> = range
                .hot_mirror_replicas()
                .iter()
                .filter(|r| node_id_from_identity(r) != primary_target_id)
                .cloned()
                .collect();
            let reason = OperatorReason::new(
                operator_reason
                    .unwrap_or("disaster recovery restore from validated archive replica"),
            )
            .map_err(|e| RedDBError::InvalidOperation(e.to_string()))?;
            let recovery_req = ArchiveRecoveryRequest::new(
                coll_id.clone(),
                RangeId::new(range_id),
                node_identity_for_id(&primary_target_id),
                latest_wm,
                mode,
                ForceTransitionCapability::granted_to(self.local_identity.clone()),
                reason,
            )
            .with_replicas(new_replicas)
            .with_restored_archive(restored);
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            let recovery_outcome =
                recover_archive_replica(&mut catalog_copy, &recovery_req, now_ms)
                    .map_err(|err| RedDBError::InvalidOperation(err.to_string()))?;
            is_zero_rpo = recovery_outcome.is_zero_rpo();
            rpo_lsn = recovery_outcome.rpo_lsn();
            let updated_range = catalog_copy
                .range(&coll_id, RangeId::new(range_id))
                .cloned()
                .ok_or_else(|| {
                    RedDBError::Internal("recovered range missing from catalog".to_string())
                })?;
            new_ownership_epoch = updated_range.epoch().value();
            ownership_promoted_to = Some(primary_target_id.clone());
            let event = ClusterCatalogEvent::UpdateRange {
                range: WireRangeOwnership::from_range(&updated_range),
            };
            let payload =
                serde_json::to_vec(&event).map_err(|e| RedDBError::Internal(e.to_string()))?;
            let reply = self
                .supervisor
                .propose_to_leader(DurableControlPlaneKind::OwnershipTransition, payload)
                .await
                .map_err(RedDBError::Internal)?;
            if !reply.committed {
                return Err(RedDBError::Internal(format!(
                    "failed to commit archive recovery ownership transition: {}",
                    reply.error
                )));
            }
            self.apply_catalog_event(event);
        } else {
            let covers = restored_wm.term > latest_wm.term
                || (restored_wm.term == latest_wm.term && restored_wm.lsn >= latest_wm.lsn);
            if covers {
                is_zero_rpo = true;
                rpo_lsn = 0;
            } else {
                let gap = if restored_wm.term == latest_wm.term {
                    latest_wm.lsn.saturating_sub(restored_wm.lsn)
                } else {
                    latest_wm.lsn
                };
                if mode == ArchiveRecoveryMode::RequireFullWatermark {
                    return Err(RedDBError::InvalidOperation(format!(
                        "archive `{archive_id}` watermark (term={}, lsn={}) is behind latest committed watermark (term={}, lsn={}); pass force_with_rpo_evidence=true to restore with RPO gap of {gap} LSNs",
                        restored_wm.term, restored_wm.lsn, latest_wm.term, latest_wm.lsn
                    )));
                }
                is_zero_rpo = false;
                rpo_lsn = gap;
            }
        }
        let mut targets: Vec<String> = Vec::new();
        if let Some(explicit) = target_node_id.filter(|s| !s.trim().is_empty()) {
            targets.push(explicit.to_string());
        } else {
            targets.push(primary_target_id.clone());
        }
        if repair_all_replicas && target_node_id.is_none() {
            if let Some(cur) = self.catalog.read().range(&coll_id, RangeId::new(range_id)) {
                let live_remote = self.supervisor.recently_seen_peers(Duration::from_millis(
                    self.config.failover_unreachable_ms.max(1_500),
                ));
                let owner_id = node_id_from_identity(cur.owner());
                if !targets.contains(&owner_id)
                    && (owner_id == self.config.node_id || live_remote.contains(&owner_id))
                {
                    targets.push(owner_id);
                }
                for rep in cur.hot_mirror_replicas() {
                    let rid = node_id_from_identity(rep);
                    if !targets.contains(&rid)
                        && (rid == self.config.node_id || live_remote.contains(&rid))
                    {
                        targets.push(rid);
                    }
                }
            }
        }
        let apply_term = self
            .supervisor
            .current_term()
            .max(latest_wm.term)
            .max(restored_wm.term)
            .max(1);
        let effective_watermark_lsn = restored_wm.lsn.max(latest_wm.lsn);
        for (i, rec) in decoded_records.iter_mut().enumerate() {
            rec.term = apply_term;
            rec.lsn = (i as u64) + 1;
            rec.range_id = Some(range_id);
            rec.ownership_epoch = Some(new_ownership_epoch);
        }
        let message_limit = if targets.iter().any(|id| id != &self.config.node_id) {
            crate::transport::grpc_max_message_bytes()
        } else {
            usize::MAX
        };
        let batches = snapshot_batches::prepare(
            decoded_records,
            ClusterRangeBatchRequest {
                collection: collection.to_string(),
                range_id,
                term: apply_term,
                ownership_epoch: new_ownership_epoch,
                owner_id: primary_target_id,
                snapshot_watermark_lsn: effective_watermark_lsn,
                ..Default::default()
            },
            message_limit,
        )?;
        let timeout = Duration::from_millis(CLUSTER_RPC_TIMEOUT_MS * 2);
        let mut repaired_nodes = Vec::new();
        for node_id in targets {
            if let Some((ref sql, ref shard_col)) = ddl_opt {
                let ddl_req = ClusterDdlSyncRequest {
                    collection: collection.to_string(),
                    sql: sql.clone(),
                    shard_column: shard_col.clone(),
                    origin_node_id: self.config.node_id.clone(),
                };
                if node_id == self.config.node_id {
                    let _ = self.handle_replicate_range_ddl(ddl_req);
                } else if let Some(peer) = self.peer_info(&node_id) {
                    let _ = self
                        .supervisor
                        .send_replicate_range_ddl_rpc(&peer.grpc_addr, ddl_req, timeout)
                        .await;
                }
            }
            for batch_req in batches.iter().cloned() {
                let reply = if node_id == self.config.node_id {
                    self.handle_replicate_range_batch(batch_req)
                } else {
                    let peer = self.peer_info(&node_id).ok_or_else(|| {
                        RedDBError::InvalidOperation(format!("unknown restore target `{node_id}`"))
                    })?;
                    self.supervisor
                        .send_replicate_range_batch_rpc(&peer.grpc_addr, batch_req, timeout)
                        .await
                        .map_err(|err| {
                            RedDBError::Internal(format!(
                                "restore snapshot RPC to {node_id} failed: {err}"
                            ))
                        })?
                };
                if !reply.accepted {
                    return Err(RedDBError::Internal(format!(
                        "target `{node_id}` rejected range restore for {collection}/{range_id}: {}",
                        reply.error
                    )));
                }
            }
            repaired_nodes.push(node_id);
        }
        self.healed_ranges_total.fetch_add(1, Ordering::Relaxed);
        Ok(RangeRestoreOutcome {
            archive_id,
            collection: collection.to_string(),
            range_id,
            records_restored,
            restored_watermark_term: restored_wm.term,
            restored_watermark_lsn: restored_wm.lsn,
            latest_watermark_term: latest_wm.term,
            latest_watermark_lsn: latest_wm.lsn,
            is_zero_rpo,
            rpo_lsn,
            repaired_nodes,
            ownership_promoted_to,
            new_ownership_epoch,
            data_shards_used: 0,
            parity_shards_used: 0,
            corrupt_shards_rejected: 0,
        })
    }
}

pub(crate) fn sanitize_archive_segment(raw: &str, label: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "." || trimmed == ".." {
        return Err(format!("{label} must be a non-empty safe identifier"));
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(format!(
            "{label} `{trimmed}` contains disallowed path characters"
        ));
    }
    Ok(trimmed.to_string())
}

pub(crate) fn write_file_atomic(path: &Path, bytes: &[u8]) -> Result<u64, String> {
    use std::io::Write;
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)
                .map_err(|err| format!("create dir {}: {err}", parent.display()))?;
        }
    }
    let tmp_name = format!(
        ".{}.tmp-{}",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("archive"),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    );
    let tmp_path = path.with_file_name(tmp_name);
    {
        let mut file = std::fs::File::create(&tmp_path)
            .map_err(|err| format!("create temp file {}: {err}", tmp_path.display()))?;
        file.write_all(bytes)
            .map_err(|err| format!("write temp file {}: {err}", tmp_path.display()))?;
        file.sync_all()
            .map_err(|err| format!("fsync temp file {}: {err}", tmp_path.display()))?;
    }
    #[cfg(windows)]
    if path.exists() {
        let _ = std::fs::remove_file(path);
    }
    std::fs::rename(&tmp_path, path).map_err(|err| {
        let _ = std::fs::remove_file(&tmp_path);
        format!("rename {} -> {}: {err}", tmp_path.display(), path.display())
    })?;
    Ok(bytes.len() as u64)
}
