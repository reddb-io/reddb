use crate::api::RedDBError;
use crate::replication::replica::ReplicaBootstrapper;
use crate::replication::request_auth::ReplicaRequestAuth;
use crate::runtime::impl_primary_replica_file::NewCopyError;
use crate::runtime::RedDBRuntime;
use crate::telemetry::admin_intent_log::AdminIntentLog;
use reddb_wire::replication::BaseBackupChunk;

impl RedDBRuntime {
    pub(crate) async fn stage_primary_replica_rebootstrap_from_snapshot(
        &self,
        client: &mut crate::grpc::proto::red_db_client::RedDbClient<tonic::transport::Channel>,
        chunk_bytes: usize,
    ) -> Result<Option<u64>, NewCopyError> {
        let staged = self.fetch_and_stage_new_copy(client, chunk_bytes).await;
        if matches!(
            staged,
            Err(NewCopyError::NeedsUpdate(_) | NewCopyError::Failed(_))
        ) {
            if let Some(data_path) = self.db().options().data_path.as_ref() {
                reddb_file::discard_unusable_rebootstrap_copy(data_path);
            }
        }
        staged
    }

    async fn fetch_and_stage_new_copy(
        &self,
        client: &mut crate::grpc::proto::red_db_client::RedDbClient<tonic::transport::Channel>,
        chunk_bytes: usize,
    ) -> Result<Option<u64>, NewCopyError> {
        let Some(parts_root) = self.replica_rebootstrap_staging_root() else {
            return Ok(None);
        };
        let Some(pending_path) = self.replica_rebootstrap_pending_path() else {
            return Ok(None);
        };
        let data_path = self
            .db()
            .options()
            .data_path
            .clone()
            .ok_or_else(|| RedDBError::internal("replica data path unavailable"))?;
        let intent_log_path = reddb_file::layout::rebootstrap_intent_log_path(&data_path);
        let intent_log = AdminIntentLog::open(intent_log_path).map_err(RedDBError::internal)?;
        let replica_id = self.resolve_replica_id();
        let bootstrapper = ReplicaBootstrapper::new(replica_id.clone());
        let source_lsn = self.config_u64("replication.last_applied_lsn", 0);
        let _ = std::fs::remove_file(&pending_path);
        let chunk_bytes = chunk_bytes.max(1);
        let (resume, mut bootstrap_handle) = match bootstrapper.resume(&intent_log) {
            Some((resume, handle)) => (Some(resume), handle),
            None => (
                None,
                bootstrapper
                    .begin(&intent_log, source_lsn, 0)
                    .map_err(RedDBError::internal)?,
            ),
        };
        let mut token: Option<String> = resume
            .as_ref()
            .and_then(|resume| resume.snapshot_token.clone());
        let mut manifest: Option<reddb_file::PrimaryReplicaBaseBackupManifest> = None;
        let mut written = std::collections::BTreeSet::new();
        let mut offset = resume
            .as_ref()
            .map(|resume| resume.snapshot_offset)
            .unwrap_or(0);
        let request_auth = ReplicaRequestAuth::from_env()
            .map_err(|message| RedDBError::InvalidOperation(message.into()))?;
        loop {
            let mut request = tonic::Request::new(crate::grpc::proto::Empty {});
            request_auth.authorize(&mut request);
            request.metadata_mut().insert(
                "x-reddb-replica-id",
                replica_id
                    .parse()
                    .map_err(|err| crate::err!(Internal, "replica id metadata: {err}"))?,
            );
            request.metadata_mut().insert(
                "x-reddb-snapshot-max-bytes",
                chunk_bytes
                    .to_string()
                    .parse()
                    .map_err(|err| crate::err!(Internal, "snapshot max bytes: {err}"))?,
            );
            request.metadata_mut().insert(
                "x-reddb-snapshot-offset",
                offset
                    .to_string()
                    .parse()
                    .map_err(|err| crate::err!(Internal, "snapshot offset: {err}"))?,
            );
            if let Some(token) = &token {
                request.metadata_mut().insert(
                    "x-reddb-snapshot-token",
                    token
                        .parse()
                        .map_err(|err| crate::err!(Internal, "snapshot token metadata: {err}"))?,
                );
            }
            let response = client
                .replication_snapshot(request)
                .await
                .map_err(|err| NewCopyError::Interrupted(err.to_string()))?;
            let payload = BaseBackupChunk::decode_json(response.into_inner().payload.as_bytes())
                .map_err(|err| crate::err!(Internal, "parse replication snapshot: {err}"))?;
            if token.is_none() {
                token = payload.snapshot_token.clone();
            }
            let staged =
                crate::replication::replica::stage_basebackup_snapshot_chunk(&payload, &parts_root)
                    .map_err(RedDBError::internal)?
                    .ok_or_else(|| {
                        RedDBError::internal(
                            "replication snapshot did not include basebackup payload",
                        )
                    })?;
            if let (0, Ok(Some(part))) = (staged.snapshot_offset, payload.basebackup_chunk_part()) {
                if let Some(version) = reddb_file::version_of_newer_copy(part.bytes) {
                    return Err(NewCopyError::NeedsUpdate(version));
                }
            }
            if let Some(existing) = &manifest {
                crate::bail_if!(
                    existing != &staged.manifest,
                    RedDBError::internal(
                        "replication snapshot basebackup manifest changed while downloading"
                    )
                    .into()
                );
            } else {
                manifest = Some(staged.manifest.clone());
                written.extend(
                    crate::replication::replica::recover_staged_basebackup_chunks(
                        &staged.manifest,
                        &parts_root,
                    )
                    .map_err(RedDBError::internal)?,
                );
            }
            if let Some(ordinal) = staged.chunk_ordinal {
                written.insert(ordinal);
            }
            let current = manifest
                .as_ref()
                .expect("manifest set after staging basebackup chunk");
            if current
                .chunks
                .iter()
                .all(|chunk| written.contains(&chunk.ordinal))
            {
                current
                    .verify_snapshot_parts(&parts_root)
                    .map_err(RedDBError::internal)?;
                let snapshot_token = token.as_deref().ok_or_else(|| {
                    RedDBError::internal("replication snapshot omitted its installation token")
                })?;
                let checkpoint_lsn = self
                    .materialize_primary_replica_basebackup_snapshot_for_replica(
                        current,
                        &parts_root,
                        &pending_path,
                        Some(&replica_id),
                        Some(snapshot_token),
                    )?;
                let data_path = self
                    .db()
                    .options()
                    .data_path
                    .clone()
                    .ok_or_else(|| RedDBError::internal("replica data path unavailable"))?;
                reddb_file::write_rebootstrap_ready_marker(
                    &data_path,
                    &reddb_file::ReplicaRebootstrapReadyMarker {
                        pending_path: pending_path.clone(),
                        checkpoint_lsn,
                        timeline: current.timeline,
                    },
                )
                .map_err(RedDBError::internal)?;
                self.db().store().set_config_tree(
                    "replication",
                    &crate::json!({
                        "state": "rebootstrap_ready",
                        "rebootstrap_pending_path": pending_path.display().to_string(),
                        "rebootstrap_checkpoint_lsn": checkpoint_lsn,
                        "rebootstrap_timeline": current.timeline.0,
                    }),
                );
                bootstrap_handle
                    .complete(current.chunks.len() as u64, 0)
                    .map_err(RedDBError::internal)?;
                return Ok(Some(checkpoint_lsn));
            }
            let next = current
                .chunks
                .iter()
                .find(|chunk| !written.contains(&chunk.ordinal))
                .ok_or_else(|| RedDBError::internal("basebackup chunk tracking stalled"))?;
            offset = next.snapshot_offset;
            if let Some(snapshot_token) = token.as_deref() {
                bootstrap_handle
                    .checkpoint_snapshot_transfer(
                        snapshot_token,
                        offset,
                        source_lsn,
                        written.len() as u64,
                    )
                    .map_err(RedDBError::internal)?;
            }
        }
    }
}
