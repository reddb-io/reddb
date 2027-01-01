use std::io;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const PG_PROTOCOL_V3: u32 = 3 << 16;
pub const PG_PROTOCOL_V3_2: u32 = PG_PROTOCOL_V3 | 2;

pub const PG_SSL_REQUEST: u32 = 80877103;
pub const PG_GSSENC_REQUEST: u32 = 80877104;
pub const PG_CANCEL_REQUEST: u32 = 80877102;

#[derive(Debug)]
pub enum PgWireError {
    Io(io::Error),
    Protocol(String),
    Eof,
}

impl From<io::Error> for PgWireError {
    fn from(err: io::Error) -> Self {
        if err.kind() == io::ErrorKind::UnexpectedEof {
            PgWireError::Eof
        } else {
            PgWireError::Io(err)
        }
    }
}

impl std::fmt::Display for PgWireError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PgWireError::Io(e) => write!(f, "pg wire io: {e}"),
            PgWireError::Protocol(m) => write!(f, "pg wire protocol: {m}"),
            PgWireError::Eof => write!(f, "pg wire eof"),
        }
    }
}

impl std::error::Error for PgWireError {}

#[derive(Debug, Clone)]
pub enum FrontendMessage {
    Startup(StartupParams),
    SslRequest,
    GssEncRequest,
    CancelRequest { pid: u32, key: Vec<u8> },
    UnsupportedVersion(u32),
    Query(String),
    Parse(ParseMessage),
    Bind(BindMessage),
    Describe(DescribeMessage),
    Execute(ExecuteMessage),
    CopyData(Vec<u8>),
    CopyDone,
    CopyFail(String),
    Close(CloseMessage),
    PasswordMessage(Vec<u8>),
    Terminate,
    Flush,
    Sync,
    Unknown { tag: u8, payload: Vec<u8> },
}

#[derive(Debug, Clone)]
pub struct ParseMessage {
    pub statement: String,
    pub query: String,
    pub param_type_oids: Vec<u32>,
}

#[derive(Debug, Clone)]
pub struct BindMessage {
    pub portal: String,
    pub statement: String,
    pub param_format_codes: Vec<i16>,
    pub params: Vec<Option<Vec<u8>>>,
    pub result_format_codes: Vec<i16>,
}

#[derive(Debug, Clone)]
pub struct DescribeMessage {
    pub target: DescribeTarget,
    pub name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DescribeTarget {
    Statement,
    Portal,
}

#[derive(Debug, Clone)]
pub struct ExecuteMessage {
    pub portal: String,
    pub max_rows: u32,
}

#[derive(Debug, Clone)]
pub struct CloseMessage {
    pub target: DescribeTarget,
    pub name: String,
}

#[derive(Debug, Clone)]
pub struct StartupParams {
    pub version: u32,
    pub params: Vec<(String, String)>,
}

impl StartupParams {
    pub fn get(&self, key: &str) -> Option<&str> {
        self.params
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }
}

#[derive(Debug, Clone)]
pub enum BackendMessage {
    NotificationResponse {
        pid: u32,
        channel: String,
        payload: String,
    },
    CopyOut(u16),
    CopyIn(u16),
    CopyBoth,
    CopyData(Vec<u8>),
    CopyDone,
    AuthenticationOk,
    AuthenticationCleartextPassword,
    AuthenticationSasl {
        channel_binding: bool,
    },
    AuthenticationSaslContinue(String),
    AuthenticationSaslFinal(String),
    ParameterStatus {
        name: String,
        value: String,
    },
    BackendKeyData {
        pid: u32,
        key: Vec<u8>,
    },
    NegotiateProtocolVersion {
        version: u32,
        options: Vec<String>,
    },
    ReadyForQuery(TransactionStatus),
    RowDescription(Vec<ColumnDescriptor>),
    DataRow(Vec<Option<Vec<u8>>>),
    CommandComplete(String),
    ParseComplete,
    BindComplete,
    CloseComplete,
    ParameterDescription(Vec<u32>),
    PortalSuspended,
    NoData,
    ErrorResponse {
        severity: String,
        code: String,
        message: String,
    },
    NoticeResponse {
        message: String,
    },
    EmptyQueryResponse,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionStatus {
    Idle,
    InTransaction,
    Failed,
}

impl TransactionStatus {
    pub fn as_byte(self) -> u8 {
        match self {
            TransactionStatus::Idle => b'I',
            TransactionStatus::InTransaction => b'T',
            TransactionStatus::Failed => b'E',
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct ColumnDescriptor {
    pub name: String,
    pub table_oid: u32,
    pub column_attr: i16,
    pub type_oid: u32,
    pub type_size: i16,
    pub type_mod: i32,
    pub format: i16,
}

pub async fn read_startup<R: AsyncRead + Unpin>(
    stream: &mut R,
) -> Result<FrontendMessage, PgWireError> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf);
    crate::bail_if!(
        !(8..=65536).contains(&len),
        PgWireError::Protocol(format!("startup length {len} out of range"))
    );
    let body_len = (len as usize) - 4;
    let mut body = vec![0u8; body_len];
    stream.read_exact(&mut body).await?;
    crate::bail_if!(
        body_len < 4,
        PgWireError::Protocol("startup payload too short".into())
    );
    let version = u32::from_be_bytes([body[0], body[1], body[2], body[3]]);
    match version {
        PG_SSL_REQUEST => Ok(FrontendMessage::SslRequest),
        PG_GSSENC_REQUEST => Ok(FrontendMessage::GssEncRequest),
        version if version >> 16 == 3 => {
            let mut params: Vec<(String, String)> = Vec::new();
            let mut pos = 4usize;
            while pos < body_len {
                if body[pos] == 0 {
                    break;
                }
                let key = read_cstring(&body, &mut pos)?;
                crate::bail_if!(
                    pos >= body_len,
                    PgWireError::Protocol("startup parameter missing value".into(),)
                );
                let value = read_cstring(&body, &mut pos)?;
                params.push((key, value));
            }
            crate::bail_if!(
                pos + 1 != body_len,
                PgWireError::Protocol("invalid startup terminator".into())
            );
            Ok(FrontendMessage::Startup(StartupParams { version, params }))
        }
        PG_CANCEL_REQUEST if (12..=264).contains(&body_len) => Ok(FrontendMessage::CancelRequest {
            pid: u32::from_be_bytes(body[4..8].try_into().expect("checked cancel header")),
            key: body[8..].to_vec(),
        }),
        PG_CANCEL_REQUEST => Err(PgWireError::Protocol("invalid cancel key length".into())),
        _ => Ok(FrontendMessage::UnsupportedVersion(version)),
    }
}

pub async fn read_frame<R: AsyncRead + Unpin>(
    stream: &mut R,
) -> Result<FrontendMessage, PgWireError> {
    let mut tag_buf = [0u8; 1];
    match stream.read_exact(&mut tag_buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Err(PgWireError::Eof),
        Err(e) => return Err(PgWireError::Io(e)),
    }
    read_frame_after_tag(stream, tag_buf[0]).await
}

pub(super) async fn read_frame_after_tag<R: AsyncRead + Unpin>(
    stream: &mut R,
    tag: u8,
) -> Result<FrontendMessage, PgWireError> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf);
    let max_frame_len = if tag == b'd' { 16_777_216 } else { 1_048_576 };
    crate::bail_if!(
        !(4..=max_frame_len).contains(&len),
        PgWireError::Protocol(format!("frame length {len} out of bounds"))
    );
    let payload_len = (len as usize) - 4;
    if tag == b'd' {
        let mut payload = vec![0u8; payload_len];
        stream.read_exact(&mut payload).await?;
        return Ok(FrontendMessage::CopyData(payload));
    }
    if tag == b'p' {
        let mut payload = vec![0u8; payload_len];
        stream.read_exact(&mut payload).await?;
        return Ok(FrontendMessage::PasswordMessage(payload));
    }
    let mut stack_buf = [0u8; 512];
    let mut heap_buf = Vec::new();
    let payload: &[u8] = if payload_len <= stack_buf.len() {
        let slice = &mut stack_buf[..payload_len];
        stream.read_exact(slice).await?;
        slice
    } else {
        heap_buf.resize(payload_len, 0);
        stream.read_exact(&mut heap_buf).await?;
        &heap_buf
    };
    Ok(match tag {
        b'Q' => {
            let mut pos = 0;
            let query = read_cstring(payload, &mut pos)?;
            FrontendMessage::Query(query)
        }
        b'P' => FrontendMessage::Parse(parse_parse_message(payload)?),
        b'B' => FrontendMessage::Bind(parse_bind_message(payload)?),
        b'D' => FrontendMessage::Describe(parse_describe_message(payload)?),
        b'E' => FrontendMessage::Execute(parse_execute_message(payload)?),
        b'C' => FrontendMessage::Close(parse_close_message(payload)?),
        b'c' => {
            crate::bail_if!(
                !payload.is_empty(),
                PgWireError::Protocol("CopyDone message must have an empty payload".into(),)
            );
            FrontendMessage::CopyDone
        }
        b'f' => {
            let mut pos = 0;
            let reason = if payload.is_empty() {
                String::new()
            } else {
                read_cstring(payload, &mut pos)?
            };
            FrontendMessage::CopyFail(reason)
        }
        b'X' => FrontendMessage::Terminate,
        b'H' => FrontendMessage::Flush,
        b'S' => FrontendMessage::Sync,
        other => FrontendMessage::Unknown {
            tag: other,
            payload: payload.to_vec(),
        },
    })
}

pub(super) enum CopyFrameKind {
    CopyData,
    CopyDone,
    CopyFail(String),
    Flush,
    Sync,
    Other(u8),
}

pub(super) async fn read_copy_frame_into<R: AsyncRead + Unpin>(
    stream: &mut R,
    dst: &mut Vec<u8>,
) -> Result<CopyFrameKind, PgWireError> {
    let mut hdr = [0u8; 5];
    match stream.read_exact(&mut hdr).await {
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Err(PgWireError::Eof),
        Err(e) => return Err(PgWireError::Io(e)),
    }
    let tag = hdr[0];
    let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]);
    let max_frame_len = if tag == b'd' { 16_777_216 } else { 1_048_576 };
    crate::bail_if!(
        !(4..=max_frame_len).contains(&len),
        PgWireError::Protocol(format!("frame length {len} out of bounds"))
    );
    let payload_len = (len as usize) - 4;
    if tag == b'd' {
        let start = dst.len();
        dst.resize(start + payload_len, 0);
        stream.read_exact(&mut dst[start..]).await?;
        return Ok(CopyFrameKind::CopyData);
    }
    let mut stack_buf = [0u8; 512];
    let mut heap_buf = Vec::new();
    let payload: &[u8] = if payload_len <= stack_buf.len() {
        let slice = &mut stack_buf[..payload_len];
        stream.read_exact(slice).await?;
        slice
    } else {
        heap_buf.resize(payload_len, 0);
        stream.read_exact(&mut heap_buf).await?;
        &heap_buf
    };
    Ok(match tag {
        b'c' => {
            crate::bail_if!(
                !payload.is_empty(),
                PgWireError::Protocol("CopyDone message must have an empty payload".into(),)
            );
            CopyFrameKind::CopyDone
        }
        b'f' => {
            let mut pos = 0;
            let reason = if payload.is_empty() {
                String::new()
            } else {
                read_cstring(payload, &mut pos)?
            };
            CopyFrameKind::CopyFail(reason)
        }
        b'H' => CopyFrameKind::Flush,
        b'S' => CopyFrameKind::Sync,
        other => CopyFrameKind::Other(other),
    })
}

pub async fn write_raw_byte<W: AsyncWrite + Unpin>(
    stream: &mut W,
    byte: u8,
) -> Result<(), PgWireError> {
    stream.write_all(&[byte]).await?;
    Ok(())
}

pub async fn write_frame<W: AsyncWrite + Unpin>(
    stream: &mut W,
    msg: &BackendMessage,
) -> Result<(), PgWireError> {
    match msg {
        BackendMessage::ReadyForQuery(status) => {
            let frame = [b'Z', 0, 0, 0, 5, status.as_byte()];
            stream.write_all(&frame).await?;
            return Ok(());
        }
        BackendMessage::ParseComplete => {
            stream.write_all(&[b'1', 0, 0, 0, 4]).await?;
            return Ok(());
        }
        BackendMessage::BindComplete => {
            stream.write_all(&[b'2', 0, 0, 0, 4]).await?;
            return Ok(());
        }
        BackendMessage::CloseComplete => {
            stream.write_all(&[b'3', 0, 0, 0, 4]).await?;
            return Ok(());
        }
        BackendMessage::NoData => {
            stream.write_all(&[b'n', 0, 0, 0, 4]).await?;
            return Ok(());
        }
        BackendMessage::EmptyQueryResponse => {
            stream.write_all(&[b'I', 0, 0, 0, 4]).await?;
            return Ok(());
        }
        BackendMessage::CopyDone => {
            stream.write_all(&[b'c', 0, 0, 0, 4]).await?;
            return Ok(());
        }
        BackendMessage::CommandComplete(tag)
            if tag.len() <= 240 && !tag.as_bytes().contains(&0) =>
        {
            let payload_len = tag.len() + 1;
            let len_bytes = ((payload_len + 4) as u32).to_be_bytes();
            let mut stack = [0u8; 256];
            stack[0] = b'C';
            stack[1..5].copy_from_slice(&len_bytes);
            stack[5..5 + tag.len()].copy_from_slice(tag.as_bytes());
            stack[5 + tag.len()] = 0;
            stream.write_all(&stack[..6 + tag.len()]).await?;
            return Ok(());
        }
        _ => {}
    }
    let (tag, payload) = encode_backend(msg);
    let len_bytes = ((payload.len() + 4) as u32).to_be_bytes();
    let header = [tag, len_bytes[0], len_bytes[1], len_bytes[2], len_bytes[3]];
    stream.write_all(&header).await?;
    if !payload.is_empty() {
        stream.write_all(&payload).await?;
    }
    Ok(())
}

fn sanitize_cstring_bytes(input: &[u8]) -> std::borrow::Cow<'_, [u8]> {
    if !input.contains(&0) {
        return std::borrow::Cow::Borrowed(input);
    }
    let mut out = Vec::with_capacity(input.len() + 8);
    for &b in input {
        if b == 0 {
            out.extend_from_slice(&[0xEF, 0xBF, 0xBD]);
        } else {
            out.push(b);
        }
    }
    std::borrow::Cow::Owned(out)
}

#[inline]
fn push_cstring(buf: &mut Vec<u8>, value: &str) {
    buf.extend_from_slice(&sanitize_cstring_bytes(value.as_bytes()));
    buf.push(0);
}

fn encode_backend(msg: &BackendMessage) -> (u8, Vec<u8>) {
    match msg {
        BackendMessage::AuthenticationOk => (b'R', vec![0, 0, 0, 0]),
        BackendMessage::AuthenticationCleartextPassword => (b'R', vec![0, 0, 0, 3]),
        BackendMessage::AuthenticationSasl { channel_binding } => {
            let mut buf = 10u32.to_be_bytes().to_vec();
            if *channel_binding {
                push_cstring(&mut buf, "SCRAM-SHA-256-PLUS");
            }
            push_cstring(&mut buf, "SCRAM-SHA-256");
            buf.push(0);
            (b'R', buf)
        }
        BackendMessage::AuthenticationSaslContinue(message)
        | BackendMessage::AuthenticationSaslFinal(message) => {
            let code = if matches!(msg, BackendMessage::AuthenticationSaslFinal(_)) {
                12u32
            } else {
                11u32
            };
            let mut buf = code.to_be_bytes().to_vec();
            buf.extend_from_slice(message.as_bytes());
            (b'R', buf)
        }
        BackendMessage::ParameterStatus { name, value } => {
            let mut buf = Vec::with_capacity(name.len() + value.len() + 2);
            push_cstring(&mut buf, name);
            push_cstring(&mut buf, value);
            (b'S', buf)
        }
        BackendMessage::BackendKeyData { pid, key } => {
            let mut buf = Vec::with_capacity(4 + key.len());
            buf.extend_from_slice(&pid.to_be_bytes());
            buf.extend_from_slice(key);
            (b'K', buf)
        }
        BackendMessage::NegotiateProtocolVersion { version, options } => {
            let mut buf = version.to_be_bytes().to_vec();
            buf.extend_from_slice(&(options.len() as u32).to_be_bytes());
            for name in options {
                push_cstring(&mut buf, name);
            }
            (b'v', buf)
        }
        BackendMessage::ReadyForQuery(status) => (b'Z', vec![status.as_byte()]),
        BackendMessage::RowDescription(cols) => {
            let capacity = 2 + cols.iter().map(|col| col.name.len() + 19).sum::<usize>();
            let mut buf = Vec::with_capacity(capacity);
            buf.extend_from_slice(&(cols.len() as i16).to_be_bytes());
            for col in cols {
                push_cstring(&mut buf, &col.name);
                buf.extend_from_slice(&col.table_oid.to_be_bytes());
                buf.extend_from_slice(&col.column_attr.to_be_bytes());
                buf.extend_from_slice(&col.type_oid.to_be_bytes());
                buf.extend_from_slice(&col.type_size.to_be_bytes());
                buf.extend_from_slice(&col.type_mod.to_be_bytes());
                buf.extend_from_slice(&col.format.to_be_bytes());
            }
            (b'T', buf)
        }
        BackendMessage::DataRow(fields) => {
            let cap = 2 + fields
                .iter()
                .map(|f| 4 + f.as_ref().map_or(0, Vec::len))
                .sum::<usize>();
            let mut buf = Vec::with_capacity(cap);
            buf.extend_from_slice(&(fields.len() as i16).to_be_bytes());
            for field in fields {
                match field {
                    None => {
                        buf.extend_from_slice(&(-1i32).to_be_bytes());
                    }
                    Some(bytes) => {
                        buf.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                        buf.extend_from_slice(bytes);
                    }
                }
            }
            (b'D', buf)
        }
        BackendMessage::CommandComplete(tag) => {
            let mut buf = Vec::with_capacity(tag.len() + 1);
            push_cstring(&mut buf, tag);
            (b'C', buf)
        }
        BackendMessage::ParseComplete => (b'1', Vec::new()),
        BackendMessage::BindComplete => (b'2', Vec::new()),
        BackendMessage::CloseComplete => (b'3', Vec::new()),
        BackendMessage::ParameterDescription(oids) => {
            let mut buf = Vec::with_capacity(2 + oids.len() * 4);
            buf.extend_from_slice(&(oids.len() as i16).to_be_bytes());
            for oid in oids {
                buf.extend_from_slice(&oid.to_be_bytes());
            }
            (b't', buf)
        }
        BackendMessage::PortalSuspended => (b's', Vec::new()),
        BackendMessage::NoData => (b'n', Vec::new()),
        BackendMessage::ErrorResponse {
            severity,
            code,
            message,
        } => {
            let mut buf = Vec::new();
            buf.push(b'S');
            push_cstring(&mut buf, severity);
            buf.push(b'V');
            push_cstring(&mut buf, severity);
            buf.push(b'C');
            push_cstring(&mut buf, code);
            buf.push(b'M');
            push_cstring(&mut buf, message);
            buf.push(0);
            (b'E', buf)
        }
        BackendMessage::NoticeResponse { message } => {
            let mut buf = Vec::new();
            buf.push(b'S');
            buf.extend_from_slice(b"NOTICE");
            buf.push(0);
            buf.push(b'M');
            push_cstring(&mut buf, message);
            buf.push(0);
            (b'N', buf)
        }
        BackendMessage::NotificationResponse {
            pid,
            channel,
            payload,
        } => {
            let mut data = pid.to_be_bytes().to_vec();
            push_cstring(&mut data, channel);
            push_cstring(&mut data, payload);
            (b'A', data)
        }
        BackendMessage::CopyOut(columns) | BackendMessage::CopyIn(columns) => {
            let mut data = vec![0];
            data.extend(columns.to_be_bytes());
            data.resize(3 + 2 * usize::from(*columns), 0);
            let tag = if matches!(msg, BackendMessage::CopyIn(_)) {
                b'G'
            } else {
                b'H'
            };
            (tag, data)
        }
        BackendMessage::CopyBoth => (b'W', vec![0, 0, 0]),
        BackendMessage::CopyData(data) => (b'd', data.clone()),
        BackendMessage::CopyDone => (b'c', vec![]),
        BackendMessage::EmptyQueryResponse => (b'I', Vec::new()),
    }
}

fn read_cstring(buf: &[u8], pos: &mut usize) -> Result<String, PgWireError> {
    read_cstring_str(buf, pos).map(str::to_owned)
}

pub(super) fn read_cstring_str<'a>(buf: &'a [u8], pos: &mut usize) -> Result<&'a str, PgWireError> {
    let start = *pos;
    let rel = buf[start..]
        .iter()
        .position(|&b| b == 0)
        .ok_or_else(|| PgWireError::Protocol("cstring missing terminator".into()))?;
    let end = start + rel;
    let s = std::str::from_utf8(&buf[start..end])
        .map_err(|e| PgWireError::Protocol(format!("invalid utf8: {e}")))?;
    *pos = end + 1;
    Ok(s)
}

pub(super) fn parse_query_str(payload: &[u8]) -> Result<&str, PgWireError> {
    let mut pos = 0;
    read_cstring_str(payload, &mut pos)
}

pub(super) fn parse_parse_message(payload: &[u8]) -> Result<ParseMessage, PgWireError> {
    let mut pos = 0;
    let statement = read_cstring(payload, &mut pos)?;
    let query = read_cstring(payload, &mut pos)?;
    let nparams = read_i16(payload, &mut pos, "Parse parameter count")?;
    crate::bail_if!(
        nparams < 0,
        PgWireError::Protocol("negative Parse parameter count".into(),)
    );
    let mut param_type_oids = Vec::with_capacity(nparams as usize);
    for _ in 0..nparams {
        param_type_oids.push(read_u32(payload, &mut pos, "Parse parameter type OID")?);
    }
    ensure_consumed(payload, pos, "Parse")?;
    Ok(ParseMessage {
        statement,
        query,
        param_type_oids,
    })
}

pub(super) struct BorrowedBind<'a> {
    pub portal: &'a str,
    pub statement: &'a str,
}

pub(super) fn parse_bind_borrowed<'a>(
    payload: &'a [u8],
    param_formats_out: &mut Vec<i16>,
    param_ranges_out: &mut Vec<Option<std::ops::Range<usize>>>,
    result_formats_out: &mut Vec<i16>,
) -> Result<BorrowedBind<'a>, PgWireError> {
    param_formats_out.clear();
    param_ranges_out.clear();
    result_formats_out.clear();
    let mut pos = 0;
    let portal = read_cstring_str(payload, &mut pos)?;
    let statement = read_cstring_str(payload, &mut pos)?;
    let nformats = read_i16(payload, &mut pos, "Bind format count")?;
    crate::bail_if!(
        nformats < 0,
        PgWireError::Protocol("negative Bind format count".into())
    );
    param_formats_out.reserve(nformats as usize);
    for _ in 0..nformats {
        param_formats_out.push(read_i16(payload, &mut pos, "Bind format code")?);
    }
    let nparams = read_i16(payload, &mut pos, "Bind parameter count")?;
    crate::bail_if!(
        nparams < 0,
        PgWireError::Protocol("negative Bind parameter count".into(),)
    );
    param_ranges_out.reserve(nparams as usize);
    for _ in 0..nparams {
        let len = read_i32(payload, &mut pos, "Bind parameter length")?;
        if len == -1 {
            param_ranges_out.push(None);
        } else if len < -1 {
            return Err(PgWireError::Protocol(
                "invalid Bind parameter length".into(),
            ));
        } else {
            let start = pos;
            let _ = read_bytes(payload, &mut pos, len as usize, "Bind parameter")?;
            param_ranges_out.push(Some(start..pos));
        }
    }
    let nresult_formats = read_i16(payload, &mut pos, "Bind result format count")?;
    crate::bail_if!(
        nresult_formats < 0,
        PgWireError::Protocol("negative Bind result format count".into())
    );
    result_formats_out.reserve(nresult_formats as usize);
    for _ in 0..nresult_formats {
        result_formats_out.push(read_i16(payload, &mut pos, "Bind result format code")?);
    }
    ensure_consumed(payload, pos, "Bind")?;
    Ok(BorrowedBind { portal, statement })
}

pub(super) fn parse_describe_borrowed(
    payload: &[u8],
) -> Result<(DescribeTarget, &str), PgWireError> {
    let mut pos = 0;
    let target = read_describe_target(payload, &mut pos, "Describe")?;
    let name = read_cstring_str(payload, &mut pos)?;
    ensure_consumed(payload, pos, "Describe")?;
    Ok((target, name))
}

pub(super) fn parse_execute_borrowed(payload: &[u8]) -> Result<(&str, u32), PgWireError> {
    let mut pos = 0;
    let portal = read_cstring_str(payload, &mut pos)?;
    let max_rows = read_u32(payload, &mut pos, "Execute max rows")?;
    ensure_consumed(payload, pos, "Execute")?;
    Ok((portal, max_rows))
}

pub(super) fn parse_close_borrowed(payload: &[u8]) -> Result<(DescribeTarget, &str), PgWireError> {
    let mut pos = 0;
    let target = read_describe_target(payload, &mut pos, "Close")?;
    let name = read_cstring_str(payload, &mut pos)?;
    ensure_consumed(payload, pos, "Close")?;
    Ok((target, name))
}

fn parse_bind_message(payload: &[u8]) -> Result<BindMessage, PgWireError> {
    let mut pos = 0;
    let portal = read_cstring(payload, &mut pos)?;
    let statement = read_cstring(payload, &mut pos)?;
    let nformats = read_i16(payload, &mut pos, "Bind format count")?;
    crate::bail_if!(
        nformats < 0,
        PgWireError::Protocol("negative Bind format count".into())
    );
    let mut param_format_codes = Vec::with_capacity(nformats as usize);
    for _ in 0..nformats {
        param_format_codes.push(read_i16(payload, &mut pos, "Bind format code")?);
    }
    let nparams = read_i16(payload, &mut pos, "Bind parameter count")?;
    crate::bail_if!(
        nparams < 0,
        PgWireError::Protocol("negative Bind parameter count".into(),)
    );
    let mut params = Vec::with_capacity(nparams as usize);
    for _ in 0..nparams {
        let len = read_i32(payload, &mut pos, "Bind parameter length")?;
        if len == -1 {
            params.push(None);
        } else if len < -1 {
            return Err(PgWireError::Protocol(
                "invalid Bind parameter length".into(),
            ));
        } else {
            params.push(Some(
                read_bytes(payload, &mut pos, len as usize, "Bind parameter")?.to_vec(),
            ));
        }
    }
    let nresult_formats = read_i16(payload, &mut pos, "Bind result format count")?;
    crate::bail_if!(
        nresult_formats < 0,
        PgWireError::Protocol("negative Bind result format count".into(),)
    );
    let mut result_format_codes = Vec::with_capacity(nresult_formats as usize);
    for _ in 0..nresult_formats {
        result_format_codes.push(read_i16(payload, &mut pos, "Bind result format code")?);
    }
    ensure_consumed(payload, pos, "Bind")?;
    Ok(BindMessage {
        portal,
        statement,
        param_format_codes,
        params,
        result_format_codes,
    })
}

fn parse_describe_message(payload: &[u8]) -> Result<DescribeMessage, PgWireError> {
    let mut pos = 0;
    let target = read_describe_target(payload, &mut pos, "Describe")?;
    let name = read_cstring(payload, &mut pos)?;
    ensure_consumed(payload, pos, "Describe")?;
    Ok(DescribeMessage { target, name })
}

fn parse_execute_message(payload: &[u8]) -> Result<ExecuteMessage, PgWireError> {
    let mut pos = 0;
    let portal = read_cstring(payload, &mut pos)?;
    let max_rows = read_u32(payload, &mut pos, "Execute max rows")?;
    ensure_consumed(payload, pos, "Execute")?;
    Ok(ExecuteMessage { portal, max_rows })
}

fn parse_close_message(payload: &[u8]) -> Result<CloseMessage, PgWireError> {
    let mut pos = 0;
    let target = read_describe_target(payload, &mut pos, "Close")?;
    let name = read_cstring(payload, &mut pos)?;
    ensure_consumed(payload, pos, "Close")?;
    Ok(CloseMessage { target, name })
}

fn read_describe_target(
    payload: &[u8],
    pos: &mut usize,
    frame: &'static str,
) -> Result<DescribeTarget, PgWireError> {
    let byte = *read_bytes(payload, pos, 1, frame)?
        .first()
        .expect("one target byte");
    match byte {
        b'S' => Ok(DescribeTarget::Statement),
        b'P' => Ok(DescribeTarget::Portal),
        other => Err(PgWireError::Protocol(format!(
            "{frame} target must be 'S' or 'P', got 0x{other:02x}"
        ))),
    }
}

fn read_i16(payload: &[u8], pos: &mut usize, field: &'static str) -> Result<i16, PgWireError> {
    let bytes = read_bytes(payload, pos, 2, field)?;
    Ok(i16::from_be_bytes([bytes[0], bytes[1]]))
}

fn read_i32(payload: &[u8], pos: &mut usize, field: &'static str) -> Result<i32, PgWireError> {
    let bytes = read_bytes(payload, pos, 4, field)?;
    Ok(i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

fn read_u32(payload: &[u8], pos: &mut usize, field: &'static str) -> Result<u32, PgWireError> {
    let bytes = read_bytes(payload, pos, 4, field)?;
    Ok(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

fn read_bytes<'a>(
    payload: &'a [u8],
    pos: &mut usize,
    len: usize,
    field: &'static str,
) -> Result<&'a [u8], PgWireError> {
    let end = pos
        .checked_add(len)
        .ok_or_else(|| PgWireError::Protocol(format!("{field} length overflow")))?;
    crate::bail_if!(
        end > payload.len(),
        PgWireError::Protocol(format!("{field} truncated"))
    );
    let bytes = &payload[*pos..end];
    *pos = end;
    Ok(bytes)
}

fn ensure_consumed(payload: &[u8], pos: usize, frame: &'static str) -> Result<(), PgWireError> {
    if pos == payload.len() {
        Ok(())
    } else {
        Err(PgWireError::Protocol(format!(
            "{frame} had {} trailing bytes",
            payload.len() - pos
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn parse_startup_v3() {
        let mut payload: Vec<u8> = Vec::new();
        payload.extend_from_slice(&PG_PROTOCOL_V3.to_be_bytes());
        payload.extend_from_slice(b"user\0alice\0");
        payload.push(0);
        let len = (4 + payload.len()) as u32;
        let mut frame = Vec::new();
        frame.extend_from_slice(&len.to_be_bytes());
        frame.extend_from_slice(&payload);
        let mut cursor = std::io::Cursor::new(frame);
        let msg = read_startup(&mut cursor).await.unwrap();
        match msg {
            FrontendMessage::Startup(params) => {
                assert_eq!(params.get("user"), Some("alice"));
            }
            other => panic!("{:?}", other),
        }
    }
    #[tokio::test]
    async fn parse_ssl_request() {
        let mut frame: Vec<u8> = Vec::new();
        frame.extend_from_slice(&8u32.to_be_bytes());
        frame.extend_from_slice(&PG_SSL_REQUEST.to_be_bytes());
        let mut cursor = std::io::Cursor::new(frame);
        assert!(matches!(
            read_startup(&mut cursor).await.unwrap(),
            FrontendMessage::SslRequest
        ));
    }
    #[tokio::test]
    async fn parse_query_frame() {
        let query = "SELECT 1\0";
        let mut frame = Vec::new();
        frame.push(b'Q');
        let len = (4 + query.len()) as u32;
        frame.extend_from_slice(&len.to_be_bytes());
        frame.extend_from_slice(query.as_bytes());
        let mut cursor = std::io::Cursor::new(frame);
        match read_frame(&mut cursor).await.unwrap() {
            FrontendMessage::Query(s) => assert_eq!(s, "SELECT 1"),
            other => panic!("{:?}", other),
        }
    }
    #[tokio::test]
    async fn parse_extended_query_frames() {
        let mut parse_payload = Vec::new();
        push_test_cstring(&mut parse_payload, "");
        push_test_cstring(&mut parse_payload, "SELECT $1");
        parse_payload.extend_from_slice(&1i16.to_be_bytes());
        parse_payload.extend_from_slice(&23u32.to_be_bytes());
        let mut frame = tagged_frame(b'P', parse_payload);
        let mut cursor = std::io::Cursor::new(frame);
        match read_frame(&mut cursor).await.unwrap() {
            FrontendMessage::Parse(msg) => {
                assert_eq!(msg.statement, "");
                assert_eq!(msg.query, "SELECT $1");
                assert_eq!(msg.param_type_oids, vec![23]);
            }
            other => panic!("{other:?}"),
        }
        let mut bind_payload = Vec::new();
        push_test_cstring(&mut bind_payload, "");
        push_test_cstring(&mut bind_payload, "");
        bind_payload.extend_from_slice(&1i16.to_be_bytes());
        bind_payload.extend_from_slice(&0i16.to_be_bytes());
        bind_payload.extend_from_slice(&1i16.to_be_bytes());
        bind_payload.extend_from_slice(&2i32.to_be_bytes());
        bind_payload.extend_from_slice(b"42");
        bind_payload.extend_from_slice(&0i16.to_be_bytes());
        frame = tagged_frame(b'B', bind_payload);
        let mut cursor = std::io::Cursor::new(frame);
        match read_frame(&mut cursor).await.unwrap() {
            FrontendMessage::Bind(msg) => {
                assert_eq!(msg.portal, "");
                assert_eq!(msg.statement, "");
                assert_eq!(msg.param_format_codes, vec![0]);
                assert_eq!(msg.params, vec![Some(b"42".to_vec())]);
                assert!(msg.result_format_codes.is_empty());
            }
            other => panic!("{other:?}"),
        }
        let mut describe_payload = vec![b'P'];
        push_test_cstring(&mut describe_payload, "");
        let mut cursor = std::io::Cursor::new(tagged_frame(b'D', describe_payload));
        assert!(matches!(
            read_frame(&mut cursor).await.unwrap(),
            FrontendMessage::Describe(DescribeMessage {
                target: DescribeTarget::Portal,
                ..
            })
        ));
    }
    #[tokio::test]
    async fn emit_ready_for_query() {
        let mut out: Vec<u8> = Vec::new();
        write_frame(
            &mut out,
            &BackendMessage::ReadyForQuery(TransactionStatus::Idle),
        )
        .await
        .unwrap();
        assert_eq!(out, vec![b'Z', 0, 0, 0, 5, b'I']);
    }
    #[tokio::test]
    async fn emit_row_description_and_data_row() {
        let mut out: Vec<u8> = Vec::new();
        write_frame(
            &mut out,
            &BackendMessage::RowDescription(vec![ColumnDescriptor {
                name: "id".into(),
                type_oid: 23,
                type_size: 4,
                type_mod: -1,
                ..Default::default()
            }]),
        )
        .await
        .unwrap();
        assert_eq!(out[0], b'T');
        let mut data: Vec<u8> = Vec::new();
        write_frame(
            &mut data,
            &BackendMessage::DataRow(vec![Some(b"42".to_vec()), None]),
        )
        .await
        .unwrap();
        assert_eq!(data[0], b'D');
    }
    #[tokio::test]
    async fn emit_extended_completion_frames() {
        let mut out = Vec::new();
        write_frame(&mut out, &BackendMessage::ParseComplete)
            .await
            .unwrap();
        write_frame(&mut out, &BackendMessage::BindComplete)
            .await
            .unwrap();
        write_frame(
            &mut out,
            &BackendMessage::ParameterDescription(vec![23, 25]),
        )
        .await
        .unwrap();
        write_frame(&mut out, &BackendMessage::NoData)
            .await
            .unwrap();
        write_frame(&mut out, &BackendMessage::CloseComplete)
            .await
            .unwrap();
        assert_eq!(collect_tags(&out), vec![b'1', b'2', b't', b'n', b'3']);
    }
    fn count_nul(buf: &[u8]) -> usize {
        buf.iter().filter(|&&b| b == 0).count()
    }
    #[tokio::test]
    async fn pg3_nul_error_response_message_field_sanitized() {
        let mut out: Vec<u8> = Vec::new();
        write_frame(
            &mut out,
            &BackendMessage::ErrorResponse {
                severity: "ERROR".into(),
                code: "42000".into(),
                message: "smuggled\0M\x00injection".into(),
            },
        )
        .await
        .unwrap();
        assert_eq!(out[0], b'E');
        let body = &out[5..];
        assert_eq!(count_nul(body), 5, "{} {:?}", count_nul(body), body);
        assert!(body.windows(3).any(|w| w == [0xEF, 0xBF, 0xBD]));
    }
    #[tokio::test]
    async fn pg3_nul_notice_response_sanitized() {
        let mut out: Vec<u8> = Vec::new();
        write_frame(
            &mut out,
            &BackendMessage::NoticeResponse {
                message: "evil\0field".into(),
            },
        )
        .await
        .unwrap();
        assert_eq!(out[0], b'N');
        let body = &out[5..];
        assert_eq!(count_nul(body), 3);
        assert!(body.windows(3).any(|w| w == [0xEF, 0xBF, 0xBD]));
    }
    #[tokio::test]
    async fn pg3_nul_command_complete_sanitized() {
        let mut out: Vec<u8> = Vec::new();
        write_frame(
            &mut out,
            &BackendMessage::CommandComplete("SELECT\0;DROP".to_string()),
        )
        .await
        .unwrap();
        assert_eq!(out[0], b'C');
        let body = &out[5..];
        assert_eq!(count_nul(body), 1);
    }
    #[tokio::test]
    async fn pg3_nul_row_description_column_name_sanitized() {
        let mut out: Vec<u8> = Vec::new();
        write_frame(
            &mut out,
            &BackendMessage::RowDescription(vec![ColumnDescriptor {
                name: "evil\0col".into(),
                type_oid: 23,
                type_size: 4,
                type_mod: -1,
                ..Default::default()
            }]),
        )
        .await
        .unwrap();
        assert_eq!(out[0], b'T');
        let body = &out[5..];
        let name_region = &body[2..];
        let first_nul = name_region.iter().position(|&b| b == 0).unwrap();
        assert!(name_region[..first_nul]
            .windows(3)
            .any(|w| w == [0xEF, 0xBF, 0xBD]));
    }
    #[test]
    fn sanitize_cstring_fastpath_no_nul() {
        let s = "no nuls here";
        let out = sanitize_cstring_bytes(s.as_bytes());
        assert!(matches!(out, std::borrow::Cow::Borrowed(_)));
        assert_eq!(out, s.as_bytes());
    }
    #[test]
    fn sanitize_cstring_substitutes_nul_with_replacement_codepoint() {
        let s = b"a\0b\0c";
        let out = sanitize_cstring_bytes(s);
        assert_eq!(out.len(), 9);
        assert!(!out.contains(&0));
        assert_eq!(&out[1..4], &[0xEF, 0xBF, 0xBD]);
        assert_eq!(&out[5..8], &[0xEF, 0xBF, 0xBD]);
    }
    fn tagged_frame(tag: u8, payload: Vec<u8>) -> Vec<u8> {
        let mut frame = vec![tag];
        frame.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
        frame.extend_from_slice(&payload);
        frame
    }
    fn push_test_cstring(out: &mut Vec<u8>, value: &str) {
        out.extend_from_slice(value.as_bytes());
        out.push(0);
    }
    fn collect_tags(bytes: &[u8]) -> Vec<u8> {
        let mut tags = Vec::new();
        let mut pos = 0;
        while pos < bytes.len() {
            tags.push(bytes[pos]);
            let len = u32::from_be_bytes([
                bytes[pos + 1],
                bytes[pos + 2],
                bytes[pos + 3],
                bytes[pos + 4],
            ]) as usize;
            pos += 1 + len;
        }
        tags
    }
}
