use super::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaRelayLogRecord {
    pub lsn: u64,
    pub payload: Vec<u8>,
}

impl ReplicaRelayLogRecord {
    pub fn new(lsn: u64, payload: impl Into<Vec<u8>>) -> Self {
        Self {
            lsn,
            payload: payload.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaRelayLogSegment {
    pub timeline: TimelineId,
    pub start_lsn: u64,
    pub end_lsn: u64,
    pub records: Vec<ReplicaRelayLogRecord>,
}

impl ReplicaRelayLogSegment {
    pub fn from_records(
        timeline: TimelineId,
        records: Vec<ReplicaRelayLogRecord>,
    ) -> RdbFileResult<Self> {
        let first = records
            .first()
            .ok_or_else(|| invalid("relay segment cannot be empty"))?;
        let end_lsn = records
            .iter()
            .map(|record| record.lsn)
            .max()
            .unwrap_or(first.lsn);
        let segment = Self {
            timeline,
            start_lsn: first.lsn,
            end_lsn,
            records,
        };
        segment.validate()?;
        Ok(segment)
    }

    pub fn checksum(&self) -> RdbFileResult<u32> {
        Ok(crc32(&self.encode()?))
    }

    pub fn write_to_path(&self, path: impl AsRef<Path>) -> RdbFileResult<()> {
        write_bytes_atomically(path.as_ref(), &self.encode()?)
    }

    /// Publish the segment durably, then verify the exact bytes used for the relay ACK.
    pub fn write_verified_to_path(&self, path: &Path) -> RdbFileResult<u32> {
        let bytes = self.encode()?;
        write_bytes_atomically(path, &bytes)?;
        if fs::read(path)? != bytes {
            return Err(invalid(format!(
                "relay segment read-back mismatch at {}",
                path.display()
            )));
        }
        Ok(crc32(&bytes))
    }

    pub fn read_from_path(path: impl AsRef<Path>) -> RdbFileResult<Self> {
        Self::decode(&fs::read(path)?)
    }

    pub fn encode(&self) -> RdbFileResult<Vec<u8>> {
        self.validate()?;
        let mut out = begin_frame(RELAY_LOG_SEGMENT_MAGIC, PRIMARY_REPLICA_ARTIFACT_VERSION);
        put_u64(&mut out, self.timeline.0);
        put_u64(&mut out, self.start_lsn);
        put_u64(&mut out, self.end_lsn);
        put_u64(&mut out, self.records.len() as u64);
        for record in &self.records {
            put_u64(&mut out, record.lsn);
            let payload_len = u32::try_from(record.payload.len())
                .map_err(|_| invalid("relay record payload too large"))?;
            put_u32(&mut out, payload_len);
            out.extend_from_slice(&record.payload);
        }
        Ok(finish_frame(out))
    }

    pub fn decode(bytes: &[u8]) -> RdbFileResult<Self> {
        let (mut cursor, payload_end) =
            open_frame_v1(bytes, RELAY_LOG_SEGMENT_MAGIC, "replica relay log segment")?;
        let timeline = TimelineId(take_u64(bytes, &mut cursor, payload_end)?);
        let start_lsn = take_u64(bytes, &mut cursor, payload_end)?;
        let end_lsn = take_u64(bytes, &mut cursor, payload_end)?;
        let count = take_u64(bytes, &mut cursor, payload_end)?;
        let mut records = Vec::with_capacity(count as usize);
        for _ in 0..count {
            let lsn = take_u64(bytes, &mut cursor, payload_end)?;
            let payload_len = take_u32(bytes, &mut cursor, payload_end)? as usize;
            let payload = take_bytes(bytes, &mut cursor, payload_end, payload_len)?.to_vec();
            records.push(ReplicaRelayLogRecord { lsn, payload });
        }
        reject_trailing_bytes(bytes, cursor, payload_end, "replica relay log segment")?;
        let segment = Self {
            timeline,
            start_lsn,
            end_lsn,
            records,
        };
        segment.validate()?;
        Ok(segment)
    }

    fn validate(&self) -> RdbFileResult<()> {
        if self.records.is_empty() {
            return Err(invalid("relay segment cannot be empty"));
        }
        if self.end_lsn < self.start_lsn {
            return Err(invalid("relay segment end lsn is before start lsn"));
        }
        let mut previous = None;
        for record in &self.records {
            if record.lsn < self.start_lsn || record.lsn > self.end_lsn {
                return Err(invalid(format!(
                    "relay record lsn {} is outside segment range {}..={}",
                    record.lsn, self.start_lsn, self.end_lsn
                )));
            }
            if previous.is_some_and(|lsn| record.lsn <= lsn) {
                return Err(invalid("relay segment records are not strictly ordered"));
            }
            previous = Some(record.lsn);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelayLogSegmentRef {
    pub relative_path: PathBuf,
    pub start_lsn: u64,
    pub end_lsn: u64,
    pub checksum: u32,
}

impl RelayLogSegmentRef {
    pub fn new(
        relative_path: impl Into<PathBuf>,
        start_lsn: u64,
        end_lsn: u64,
        checksum: u32,
    ) -> RdbFileResult<Self> {
        let relative_path = relative_path.into();
        validate_relative_path(&relative_path, "relay segment")?;
        if end_lsn < start_lsn {
            return Err(invalid("relay segment end lsn is before start lsn"));
        }
        Ok(Self {
            relative_path,
            start_lsn,
            end_lsn,
            checksum,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaRelayLogManifest {
    pub replica_id: String,
    pub timeline: TimelineId,
    pub received_lsn: u64,
    pub flushed_lsn: u64,
    pub applied_lsn: u64,
    pub segments: Vec<RelayLogSegmentRef>,
}

impl ReplicaRelayLogManifest {
    pub fn new(replica_id: impl Into<String>, timeline: TimelineId) -> Self {
        Self {
            replica_id: replica_id.into(),
            timeline,
            received_lsn: 0,
            flushed_lsn: 0,
            applied_lsn: 0,
            segments: Vec::new(),
        }
    }

    pub fn push_segment(&mut self, segment: RelayLogSegmentRef) -> RdbFileResult<()> {
        if self
            .segments
            .last()
            .is_some_and(|prev| segment.start_lsn < prev.end_lsn)
        {
            return Err(invalid("relay segment overlaps previous segment"));
        }
        self.received_lsn = self.received_lsn.max(segment.end_lsn);
        self.flushed_lsn = self.flushed_lsn.max(segment.end_lsn);
        self.segments.push(segment);
        Ok(())
    }

    pub fn mark_applied(&mut self, applied_lsn: u64) -> RdbFileResult<()> {
        if applied_lsn > self.flushed_lsn {
            return Err(invalid(format!(
                "relay applied lsn {applied_lsn} is beyond flushed lsn {}",
                self.flushed_lsn
            )));
        }
        self.applied_lsn = self.applied_lsn.max(applied_lsn);
        Ok(())
    }

    pub fn ack(&self) -> RdbFileResult<ReplicaAck> {
        ReplicaAck::with_positions(
            &self.replica_id,
            self.timeline,
            self.received_lsn,
            self.flushed_lsn,
            self.flushed_lsn,
            self.applied_lsn,
        )
    }

    pub fn write_to_path(&self, path: impl AsRef<Path>) -> RdbFileResult<()> {
        write_bytes_atomically(path.as_ref(), &self.encode()?)
    }

    pub fn read_from_path(path: impl AsRef<Path>) -> RdbFileResult<Self> {
        Self::decode(&fs::read(path)?)
    }

    pub fn validate_segments(&self, relay_dir: impl AsRef<Path>) -> RdbFileResult<()> {
        let relay_dir = relay_dir.as_ref();
        for segment_ref in &self.segments {
            validate_relative_path(&segment_ref.relative_path, "relay segment")?;
            let segment =
                ReplicaRelayLogSegment::read_from_path(relay_dir.join(&segment_ref.relative_path))?;
            if segment.timeline != self.timeline {
                return Err(invalid(format!(
                    "relay segment timeline {} does not match manifest timeline {}",
                    segment.timeline.0, self.timeline.0
                )));
            }
            if segment.start_lsn != segment_ref.start_lsn || segment.end_lsn != segment_ref.end_lsn
            {
                return Err(invalid(format!(
                    "relay segment range {}..{} does not match manifest range {}..{}",
                    segment.start_lsn, segment.end_lsn, segment_ref.start_lsn, segment_ref.end_lsn
                )));
            }
            let checksum = segment.checksum()?;
            if checksum != segment_ref.checksum {
                return Err(invalid(format!(
                    "relay segment checksum mismatch: stored {:#010x}, computed {:#010x}",
                    segment_ref.checksum, checksum
                )));
            }
        }
        Ok(())
    }

    fn check_position_order(&self) -> RdbFileResult<()> {
        if self.applied_lsn > self.flushed_lsn || self.flushed_lsn > self.received_lsn {
            return Err(invalid("relay manifest positions are not ordered"));
        }
        Ok(())
    }

    pub fn encode(&self) -> RdbFileResult<Vec<u8>> {
        self.check_position_order()?;
        let mut out = begin_frame(RELAY_LOG_MANIFEST_MAGIC, PRIMARY_REPLICA_ARTIFACT_VERSION);
        put_string(&mut out, &self.replica_id);
        put_u64(&mut out, self.timeline.0);
        put_u64(&mut out, self.received_lsn);
        put_u64(&mut out, self.flushed_lsn);
        put_u64(&mut out, self.applied_lsn);
        put_u32(&mut out, self.segments.len() as u32);
        for segment in &self.segments {
            put_string(&mut out, &segment.relative_path.to_string_lossy());
            put_u64(&mut out, segment.start_lsn);
            put_u64(&mut out, segment.end_lsn);
            put_u32(&mut out, segment.checksum);
        }
        Ok(finish_frame(out))
    }

    pub fn decode(bytes: &[u8]) -> RdbFileResult<Self> {
        let (mut cursor, payload_end) = open_frame_v1(
            bytes,
            RELAY_LOG_MANIFEST_MAGIC,
            "replica relay log manifest",
        )?;
        let replica_id = take_string(bytes, &mut cursor, payload_end)?;
        let timeline = TimelineId(take_u64(bytes, &mut cursor, payload_end)?);
        let received_lsn = take_u64(bytes, &mut cursor, payload_end)?;
        let flushed_lsn = take_u64(bytes, &mut cursor, payload_end)?;
        let applied_lsn = take_u64(bytes, &mut cursor, payload_end)?;
        let count = take_u32(bytes, &mut cursor, payload_end)? as usize;
        let mut manifest = Self {
            replica_id,
            timeline,
            received_lsn,
            flushed_lsn,
            applied_lsn,
            segments: Vec::with_capacity(count),
        };
        for _ in 0..count {
            let relative_path = take_string(bytes, &mut cursor, payload_end)?;
            let start_lsn = take_u64(bytes, &mut cursor, payload_end)?;
            let end_lsn = take_u64(bytes, &mut cursor, payload_end)?;
            let checksum = take_u32(bytes, &mut cursor, payload_end)?;
            manifest.segments.push(RelayLogSegmentRef::new(
                relative_path,
                start_lsn,
                end_lsn,
                checksum,
            )?);
        }
        reject_trailing_bytes(bytes, cursor, payload_end, "replica relay log manifest")?;
        manifest.check_position_order()?;
        Ok(manifest)
    }
}
