//! Independent fixtures for the PostgreSQL wire format.
use super::protocol::{
    read_frame, write_frame, BackendMessage as Back, DescribeTarget, FrontendMessage as Front,
    TransactionStatus,
};
use super::types::{pg_param_to_param_value, PgOid};
use crate::runtime::query_request::ParamValue;

macro_rules! backend_cases {
    ($($name:ident: $message:expr, $tag:expr, $body:expr;)*) => {$(
        #[tokio::test]
        async fn $name() {
            let mut bytes = Vec::new();
            write_frame(&mut bytes, &$message).await.expect("write response");
            let expected: &[u8] = $body;
            assert_eq!(bytes[0], $tag);
            let length = u32::from_be_bytes(bytes[1..5].try_into().expect("response header"));
            assert_eq!(length as usize, expected.len() + 4);
            assert_eq!(&bytes[5..], expected);
        }
    )*};
}

backend_cases! {
    auth_ok: Back::AuthenticationOk, b'R', b"\0\0\0\0";
    auth_cleartext: Back::AuthenticationCleartextPassword, b'R', b"\0\0\0\x03";
    auth_scram: Back::AuthenticationSasl { channel_binding: false }, b'R', b"\0\0\0\nSCRAM-SHA-256\0\0";
    auth_scram_plus: Back::AuthenticationSasl { channel_binding: true }, b'R', b"\0\0\0\nSCRAM-SHA-256-PLUS\0SCRAM-SHA-256\0\0";
    auth_continue: Back::AuthenticationSaslContinue("r=nonce".into()), b'R', b"\0\0\0\x0br=nonce";
    auth_final: Back::AuthenticationSaslFinal("v=proof".into()), b'R', b"\0\0\0\x0cv=proof";
    status: Back::ParameterStatus { name: "client_encoding".into(), value: "UTF8".into() }, b'S', b"client_encoding\0UTF8\0";
    key_v30: Back::BackendKeyData { pid: 42, key: vec![1, 2, 3, 4] }, b'K', b"\0\0\0*\x01\x02\x03\x04";
    key_v32: Back::BackendKeyData { pid: 42, key: vec![7; 32] }, b'K', b"\0\0\0*\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07";
    ready_idle: Back::ReadyForQuery(TransactionStatus::Idle), b'Z', b"I";
    ready_transaction: Back::ReadyForQuery(TransactionStatus::InTransaction), b'Z', b"T";
    ready_failed: Back::ReadyForQuery(TransactionStatus::Failed), b'Z', b"E";
    parameters: Back::ParameterDescription(vec![23, 25]), b't', b"\0\x02\0\0\0\x17\0\0\0\x19";
    nullable_data: Back::DataRow(vec![Some(vec![]), None]), b'D', b"\0\x02\0\0\0\0\xff\xff\xff\xff";
    binary_data: Back::DataRow(vec![Some(vec![0, 7, 0])]), b'D', b"\0\x01\0\0\0\x03\0\x07\0";
    command: Back::CommandComplete("INSERT 0 2".into()), b'C', b"INSERT 0 2\0";
    parsed: Back::ParseComplete, b'1', b"";
    bound: Back::BindComplete, b'2', b"";
    closed: Back::CloseComplete, b'3', b"";
    suspended: Back::PortalSuspended, b's', b"";
    no_data: Back::NoData, b'n', b"";
    empty_query: Back::EmptyQueryResponse, b'I', b"";
    copy_in: Back::CopyIn(2), b'G', b"\0\0\x02\0\0\0\0";
    copy_out: Back::CopyOut(1), b'H', b"\0\0\x01\0\0";
    copy_both: Back::CopyBoth, b'W', b"\0\0\0";
    copy_data: Back::CopyData(b"1,x\n".to_vec()), b'd', b"1,x\n";
    copy_done: Back::CopyDone, b'c', b"";
    notification: Back::NotificationResponse { pid: 42, channel: "updates".into(), payload: "ready".into() }, b'A', b"\0\0\0*updates\0ready\0";
    negotiation: Back::NegotiateProtocolVersion { version: 196610, options: vec!["_pq_.opt".into()] }, b'v', b"\0\x03\0\x02\0\0\0\x01_pq_.opt\0";
    notice: Back::NoticeResponse { message: "ready".into() }, b'N', b"SNOTICE\0Mready\0\0";
    error: Back::ErrorResponse { severity: "ERROR".into(), code: "23505".into(), message: "duplicate key".into() }, b'E', b"SERROR\0VERROR\0C23505\0Mduplicate key\0\0";
}

macro_rules! frontend_cases {
    ($($name:ident: $tag:expr, $body:expr => $pattern:pat $(if $guard:expr)?,)*) => {$(
        #[tokio::test]
        async fn $name() {
            let body: &[u8] = $body;
            let mut packet = vec![$tag];
            packet.extend_from_slice(&u32::try_from(body.len() + 4).expect("fixture length").to_be_bytes());
            packet.extend_from_slice(body);
            let parsed = read_frame(&mut packet.as_slice()).await.expect("read request");
            assert!(matches!(parsed, $pattern $(if $guard)?));
        }
    )*};
}

frontend_cases! {
    simple_query: b'Q', b"SELECT 42\0" => Front::Query(sql) if sql == "SELECT 42",
    prepare_int4: b'P', b"s\0SELECT $1\0\0\x01\0\0\0\x17" =>
        Front::Parse(msg) if msg.statement == "s" && msg.query == "SELECT $1" && msg.param_type_oids == [23],
    bind_null_to_named_portal: b'B',
        b"p\0s\0\0\0\0\x01\xff\xff\xff\xff\0\x01\0\x01" =>
        Front::Bind(msg) if msg.portal == "p" && msg.statement == "s" && msg.params == [None] && msg.result_format_codes == [1],
    describe_portal: b'D', b"Pp\0" => Front::Describe(msg) if msg.target == DescribeTarget::Portal && msg.name == "p",
    describe_statement: b'D', b"Ss\0" => Front::Describe(msg) if msg.target == DescribeTarget::Statement && msg.name == "s",
    execute_two_rows: b'E', b"p\0\0\0\0\x02" => Front::Execute(msg) if msg.portal == "p" && msg.max_rows == 2,
    execute_all_unnamed: b'E', b"\0\0\0\0\0" => Front::Execute(msg) if msg.portal.is_empty() && msg.max_rows == 0,
    close_statement: b'C', b"Ss\0" => Front::Close(msg) if msg.target == DescribeTarget::Statement && msg.name == "s",
    close_portal: b'C', b"Pp\0" => Front::Close(msg) if msg.target == DescribeTarget::Portal && msg.name == "p",
    flush: b'H', b"" => Front::Flush,
    sync: b'S', b"" => Front::Sync,
    terminate: b'X', b"" => Front::Terminate,
}

macro_rules! codec_cases {
    ($($name:ident: $oid:expr, $format:expr, $input:expr => $expected:expr;)*) => {$(
        #[test]
        fn $name() {
            let actual = pg_param_to_param_value($oid.as_u32(), $format, $input)
                .expect("decode PostgreSQL parameter");
            assert_eq!(actual, $expected);
        }
    )*};
}

codec_cases! {
    null_binary: PgOid::Int4, 1, None => ParamValue::Null;
    empty_text: PgOid::Text, 0, Some(b"") => ParamValue::Text(String::new());
    negative_int2: PgOid::Int2, 1, Some(&(-12_i16).to_be_bytes()) => ParamValue::Int64(-12);
    negative_int4: PgOid::Int4, 1, Some(&i32::MIN.to_be_bytes()) => ParamValue::Int64(i64::from(i32::MIN));
    largest_int8: PgOid::Int8, 1, Some(&i64::MAX.to_be_bytes()) => ParamValue::Int64(i64::MAX);
    binary_float4: PgOid::Float4, 1, Some(&1.25_f32.to_be_bytes()) => ParamValue::Float64(1.25);
    binary_float8: PgOid::Float8, 1, Some(&(-1.25_f64).to_be_bytes()) => ParamValue::Float64(-1.25);
    binary_true: PgOid::Bool, 1, Some(b"\x01") => ParamValue::Bool(true);
    false_text: PgOid::Bool, 0, Some(b"off") => ParamValue::Bool(false);
    bytea_hex_with_zero: PgOid::Bytea, 0, Some(b"\\x0061ff") => ParamValue::Bytes(vec![0, 97, 255]);
    empty_bytea_hex: PgOid::Bytea, 0, Some(b"\\x") => ParamValue::Bytes(vec![]);
    postgres_timestamp_epoch: PgOid::TimestampTz, 1, Some(&0_i64.to_be_bytes()) => ParamValue::TimestampMs(946_684_800_000);
}
