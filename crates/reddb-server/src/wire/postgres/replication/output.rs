//! A pgoutput stream reads committed native WAL envelopes and uses PostgreSQL text tuples.
use super::super::protocol::{read_frame, FrontendMessage};
use super::*;
use crate::storage::unified::UnifiedStore;
use reddb_wire::replication::{ChangeOperation, ChangeRecord};
use regex::Regex;
use std::collections::BTreeMap;
use std::io;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    LazyLock,
};
use tokio::io::{AsyncRead, AsyncWriteExt};
use tokio::time::{interval, Duration};

static START: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?is)^\s*START_REPLICATION\s+SLOT\s+("[a-z0-9_]+"|[a-z0-9_]+)\s+LOGICAL\s+([0-9a-f]{1,8})/([0-9a-f]{1,8})\s*\((.*)\)\s*;?\s*$"#).unwrap()
});
static OPTION: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?is)^\s*([a-z_]+)\s+'((?:[^']|'')*)'\s*").unwrap());
const PG_EPOCH_MS: u64 = 946_684_800_000;
// PostgreSQL reserves 0/0 as InvalidXLogRecPtr, including on an empty publisher.
pub(super) fn wire_lsn(native: u64) -> u64 {
    native.saturating_add(1)
}
pub(super) fn format_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn as u32)
}
fn timestamp(ms: u64) -> i64 {
    (ms as i64 - PG_EPOCH_MS as i64).saturating_mul(1000)
}
fn invalid(s: &str) -> PgWireError {
    PgWireError::Protocol(s.to_string())
}

fn parse(sql: &str) -> Option<(String, u64, Vec<String>)> {
    let m = START.captures(sql)?;
    let requested =
        (u64::from_str_radix(&m[2], 16).ok()? << 32) | u64::from_str_radix(&m[3], 16).ok()?;
    let mut input = m.get(4)?.as_str();
    let mut opts = BTreeMap::new();
    loop {
        let opt = OPTION.captures(input)?;
        if opts
            .insert(opt[1].to_ascii_lowercase(), opt[2].replace("''", "'"))
            .is_some()
        {
            return None;
        }
        input = &input[opt.get(0)?.end()..];
        if input.is_empty() {
            break;
        }
        input = input.strip_prefix(',')?;
    }
    if !matches!(
        opts.remove("proto_version")?.as_str(),
        "1" | "2" | "3" | "4"
    ) {
        return None;
    }
    let names = opts.remove("publication_names")?;
    for (key, value) in opts {
        let supported = match key.as_str() {
            "streaming" => matches!(value.as_str(), "off" | "on" | "parallel" | "true" | "false"),
            "origin" => matches!(value.as_str(), "none" | "any"),
            "messages" | "binary" | "two_phase" => matches!(value.as_str(), "off" | "false" | "0"),
            _ => false,
        };
        if !supported {
            return None;
        }
    }
    let tokens = reddb_rql::Lexer::new(&names).tokenize().ok()?;
    let mut iter = tokens.iter().map(|t| &t.token);
    let mut pubs = Vec::new();
    loop {
        pubs.push(publication_identifier(iter.next()?)?);
        match iter.next()? {
            reddb_rql::Token::Eof => break,
            reddb_rql::Token::Comma => (),
            _ => return None,
        }
    }
    Some((m[1].trim_matches('"').into(), requested, pubs))
}

fn strz(out: &mut Vec<u8>, text: &str) -> Result<(), PgWireError> {
    if text.contains('\0') {
        return Err(invalid("NUL in published identifier"));
    }
    out.extend(text.as_bytes());
    out.push(0);
    Ok(())
}
fn tuple(out: &mut Vec<u8>, values: &[Option<Vec<u8>>]) -> Result<(), PgWireError> {
    out.extend(
        u16::try_from(values.len())
            .map_err(|_| invalid("too many tuple columns"))?
            .to_be_bytes(),
    );
    for value in values {
        if let Some(bytes) = value {
            out.push(b't');
            out.extend(
                i32::try_from(bytes.len())
                    .map_err(|_| invalid("tuple value too large"))?
                    .to_be_bytes(),
            );
            out.extend(bytes);
        } else {
            out.push(b'n');
        }
    }
    Ok(())
}

fn change(
    runtime: &RedDBRuntime,
    record: &ChangeRecord,
    pubs: &[String],
    out: &mut Vec<Vec<u8>>,
) -> Result<(), PgWireError> {
    let Some(relation) = &record.publication else {
        return Ok(());
    };
    if !relation.names.iter().any(|name| pubs.contains(name)) {
        return Ok(());
    }
    let oid = super::super::catalog_views::relation_oid(&record.collection).to_be_bytes();
    let mut desc = vec![b'R'];
    desc.extend(oid);
    strz(&mut desc, "public")?;
    strz(&mut desc, &record.collection)?;
    desc.push(b'd');
    desc.extend(
        u16::try_from(relation.columns.len())
            .map_err(|_| invalid("too many relation columns"))?
            .to_be_bytes(),
    );
    for (name, ty, key) in &relation.columns {
        desc.push(u8::from(*key));
        strz(&mut desc, name)?;
        desc.extend(ty.to_be_bytes());
        desc.extend((-1i32).to_be_bytes());
    }
    let tag = match record.operation {
        ChangeOperation::Insert => b'I',
        ChangeOperation::Update => b'U',
        ChangeOperation::Delete => b'D',
        _ => return Err(invalid("unsupported operation on published relation")),
    };
    let mut msg = vec![tag];
    msg.extend(oid);
    let mut new = Vec::new();
    if tag != b'D' {
        let entity = UnifiedStore::deserialize_entity(
            record
                .entity_bytes
                .as_deref()
                .ok_or_else(|| invalid("missing published row"))?,
            runtime.db().store().format_version(),
        )
        .map_err(|e| invalid(&e.to_string()))?;
        let row = entity
            .data
            .as_row()
            .ok_or_else(|| invalid("published entity is not a table row"))?;
        for (name, _, _) in &relation.columns {
            new.push(
                row.get_field(name)
                    .and_then(super::super::value_to_pg_wire_bytes),
            );
        }
    }
    if tag != b'I' {
        let key = record
            .old_key
            .as_ref()
            .ok_or_else(|| invalid("missing durable replica identity"))?;
        let mut old = Vec::new();
        let mut changed = false;
        for (i, (name, _, is_key)) in relation.columns.iter().enumerate() {
            let value = if *is_key {
                let bytes = key
                    .iter()
                    .find(|(n, _)| n == name)
                    .ok_or_else(|| invalid("replica identity column missing"))?
                    .1
                    .as_bytes()
                    .to_vec();
                if tag == b'U' && new[i].as_deref() != Some(bytes.as_slice()) {
                    changed = true;
                }
                Some(bytes)
            } else {
                None
            };
            old.push(value);
        }
        if tag == b'D' || changed {
            msg.push(b'K');
            tuple(&mut msg, &old)?;
        }
    }
    if tag != b'D' {
        msg.push(b'N');
        tuple(&mut msg, &new)?;
    }
    out.push(desc);
    out.push(msg);
    Ok(())
}

fn transaction(
    runtime: &RedDBRuntime,
    native: u64,
    bytes: &[u8],
    pubs: &[String],
) -> Result<Vec<Vec<u8>>, PgWireError> {
    let record = ChangeRecord::decode(bytes).map_err(|e| invalid(&e))?;
    let mut data = Vec::new();
    if record.operation == ChangeOperation::Transaction {
        for member in record
            .refresh_records
            .as_ref()
            .ok_or_else(|| invalid("missing transaction members"))?
        {
            let member = ChangeRecord::decode(member).map_err(|e| invalid(&e))?;
            change(runtime, &member, pubs, &mut data)?;
        }
    } else {
        change(runtime, &record, pubs, &mut data)?;
    }
    if data.is_empty() {
        return Ok(data);
    }
    let end = wire_lsn(native).to_be_bytes();
    let time = timestamp(record.timestamp).to_be_bytes();
    let mut begin = vec![b'B'];
    begin.extend(end);
    begin.extend(time);
    begin.extend(((native % (u32::MAX as u64 - 2) + 3) as u32).to_be_bytes());
    data.insert(0, begin);
    let mut commit = vec![b'C', 0];
    commit.extend(end);
    commit.extend(end);
    commit.extend(time);
    data.push(commit);
    Ok(data)
}

pub(in crate::wire::postgres) async fn start<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    runtime: &RedDBRuntime,
    auth: Option<&PgAuthContext>,
    database: &str,
    sql: &str,
) -> Result<(), PgWireError> {
    let Some((name, requested, pubs)) = parse(sql) else {
        return send_error(stream, "0A000", "unsupported pgoutput stream options").await;
    };
    if !may_stream(runtime, auth) || auth.is_none_or(|a| a.tenant.is_some()) {
        return send_error(stream, "42501", "permission denied to stream publication").await;
    }
    let db = runtime.db();
    let primary = db.replication.as_ref().expect("startup checked primary");
    let catalog = super::super::server::run_runtime_blocking(|| {
        db.load_or_bootstrap_physical_metadata(false)
            .map_err(|e| e.to_string())
    });
    match catalog {
        Ok(c) if pubs.iter().all(|p| c.pg_publication_names.contains(p)) => (),
        Ok(_) => return send_error(stream, "42704", "publication does not exist").await,
        Err(e) => return send_error(stream, "58030", &e).await,
    }
    let slot = match primary.open_pg_slot(&name, database) {
        Ok(s) => s,
        Err(e) => {
            return send_error(
                stream,
                if e.kind() == io::ErrorKind::WouldBlock {
                    "55006"
                } else {
                    "42704"
                },
                &e.to_string(),
            )
            .await
        }
    };
    let start = slot.confirmed.max(requested.saturating_sub(1));
    if start > primary.current_logical_lsn() {
        return send_error(stream, "22023", "start LSN is ahead of publisher").await;
    }
    let spool = primary
        .logical_wal_spool
        .as_ref()
        .ok_or_else(|| invalid("persistent logical WAL required"))?;
    write_frame(stream, &BackendMessage::CopyBoth).await?;
    stream.flush().await?;
    let (mut reader, mut writer) = tokio::io::split(stream);
    let delivered = AtomicU64::new(start);
    let send = async {
        let mut pos = start;
        let mut tick = interval(Duration::from_millis(250));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            if !may_stream(runtime, auth) {
                return Err(invalid("replication permission revoked"));
            }
            let records = super::super::server::run_runtime_blocking(|| {
                spool.read_since_bounded(pos, 32, 4 * 1024 * 1024)
            })?;
            for (lsn, payload) in records {
                if lsn != pos + 1 {
                    return Err(invalid("gap in retained logical WAL"));
                }
                let messages = super::super::server::run_runtime_blocking(|| {
                    transaction(runtime, lsn, &payload, &pubs)
                })?;
                for data in messages {
                    let mut frame = vec![b'w'];
                    frame.extend(wire_lsn(lsn).to_be_bytes());
                    frame.extend(wire_lsn(lsn).to_be_bytes());
                    frame.extend(timestamp(crate::utils::now_unix_millis()).to_be_bytes());
                    frame.extend(data);
                    write_frame(&mut writer, &BackendMessage::CopyData(frame)).await?;
                }
                pos = lsn;
                delivered.store(pos, Ordering::Release);
            }
            let mut keep = vec![b'k'];
            keep.extend(wire_lsn(pos).to_be_bytes());
            keep.extend(timestamp(crate::utils::now_unix_millis()).to_be_bytes());
            keep.push(0);
            write_frame(&mut writer, &BackendMessage::CopyData(keep)).await?;
            writer.flush().await?;
        }
    };
    let receive = async {
        let mut ack = slot.confirmed;
        loop {
            match read_frame(&mut reader).await? {
                FrontendMessage::Unknown { tag: b'd', payload }
                    if payload.len() == 34 && payload[0] == b'r' =>
                {
                    let flush =
                        u64::from_be_bytes(payload[9..17].try_into().unwrap()).saturating_sub(1);
                    if flush > delivered.load(Ordering::Acquire) {
                        return Err(invalid("acknowledgement exceeds delivered WAL"));
                    }
                    if flush > ack {
                        super::super::server::run_runtime_blocking(|| slot.acknowledge(flush))?;
                        ack = flush;
                    }
                }
                FrontendMessage::Unknown { tag: b'c', payload } if payload.is_empty() => {
                    return Ok(())
                }
                FrontendMessage::Terminate => return Err(PgWireError::Eof),
                _ => return Err(invalid("unexpected logical replication feedback")),
            }
        }
    };
    tokio::select! {res=send=>res?,res=receive=>res?}
    write_frame(&mut writer, &BackendMessage::CopyDone).await?;
    write_frame(
        &mut writer,
        &BackendMessage::CommandComplete("COPY 0".into()),
    )
    .await?;
    // libpq ends COPY and consumes its result before it reads the result of START_REPLICATION.
    write_frame(
        &mut writer,
        &BackendMessage::CommandComplete("START_REPLICATION".into()),
    )
    .await
}
