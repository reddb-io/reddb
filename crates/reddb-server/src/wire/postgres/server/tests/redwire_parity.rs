//! Two in-process protocol sessions against one database. Use independent
//! expectations so a matching error on both transports cannot pass.
use super::*;
use crate::wire::redwire::session::handle_session;
use reddb_wire::query_with_params::{encode_query_with_params, ParamValue as Native};
use reddb_wire::redwire::{
    build_auth_response_frame, build_bye_frame, build_client_hello_frame,
    build_query_with_params_frame, read_frame_async, write_frame_async, Frame, MessageKind,
};
use tokio::io::DuplexStream;

const INSERT: &str = "INSERT INTO cross_wire (id, title, active, score) VALUES ($1, $2, $3, $4)";
const LOOKUP: &str = "SELECT id, title, active, score FROM cross_wire WHERE id = $1";

async fn exchange(client: &mut DuplexStream, frame: Frame, kind: MessageKind) -> Frame {
    write_frame_async(client, &frame).await.unwrap();
    let reply = read_frame_async(client).await.unwrap();
    assert_eq!(reply.correlation_id, frame.correlation_id);
    assert_eq!(
        reply.kind,
        kind,
        "{}",
        String::from_utf8_lossy(&reply.payload)
    );
    reply
}

async fn native_query(
    client: &mut DuplexStream,
    id: u64,
    sql: &str,
    params: &[Native],
) -> serde_json::Value {
    let payload = encode_query_with_params(sql, params).unwrap();
    let frame = build_query_with_params_frame(id, payload).unwrap();
    let reply = exchange(client, frame, MessageKind::Result).await;
    serde_json::from_slice(&reply.payload).unwrap()
}

async fn pg_execute(
    client: &mut DuplexStream,
    bind: Vec<u8>,
    describe: bool,
    tags: &[u8],
) -> Vec<(u8, Vec<u8>)> {
    write_frontend_frame(client, b'B', bind).await;
    if describe {
        write_frontend_frame(client, b'D', describe_body(b'P', "")).await;
    }
    write_frontend_frame(client, b'E', execute_body("", 0)).await;
    write_frontend_frame(client, b'S', Vec::new()).await;
    let frames = read_until_ready(client).await;
    assert_eq!(
        frames.iter().map(|frame| frame.0).collect::<Vec<_>>(),
        tags,
        "{frames:?}"
    );
    frames
}

#[tokio::test]
async fn writes_cross_both_protocols_and_mixed_result_formats_preserve_each_field() {
    let runtime = Arc::new(RedDBRuntime::in_memory().unwrap());
    runtime.execute_query(
        "CREATE TABLE cross_wire (id INTEGER PRIMARY KEY, title TEXT, active BOOLEAN, score INTEGER)",
    ).unwrap();
    let (server, mut pg) = tokio::io::duplex(64 * 1024);
    let pg_task = tokio::spawn(handle_connection(
        server,
        runtime.clone(),
        Default::default(),
        None,
        Default::default(),
    ));
    write_startup(&mut pg).await;
    read_until_ready(&mut pg).await;

    let (server, mut native) = tokio::io::duplex(64 * 1024);
    let native_task = tokio::spawn(handle_session(server, runtime, None, None));
    native.write_all(&[1]).await.unwrap();
    exchange(
        &mut native,
        build_client_hello_frame(1, ["anonymous"], 0, None).unwrap(),
        MessageKind::HelloAck,
    )
    .await;
    exchange(
        &mut native,
        build_auth_response_frame(2, b"{}".to_vec()).unwrap(),
        MessageKind::AuthOk,
    )
    .await;

    pg_write_redwire_read(&mut pg, &mut native).await;
    redwire_write_pg_read(&mut native, &mut pg).await;
    write_frontend_frame(&mut pg, b'X', vec![]).await;
    write_frame_async(&mut native, &build_bye_frame(8).unwrap())
        .await
        .unwrap();
    pg_task.await.unwrap().unwrap();
    native_task.await.unwrap().unwrap();
}

async fn pg_write_redwire_read(pg: &mut DuplexStream, native: &mut DuplexStream) {
    // A bad Bind must discard Execute until Sync and leave the statement reusable.
    write_frontend_frame(pg, b'P', parse_body("ins", INSERT, &[23, 25, 16, 23])).await;
    let bad = bind_body(
        "",
        "ins",
        &[1],
        &[Some(&[0]), Some(b""), Some(&[0]), None],
        &[],
    );
    let frames = pg_execute(pg, bad, false, b"1EZ").await;
    assert_eq!(error_response_field(&frames[1].1, b'C'), Some("22023"));
    let insert = bind_body(
        "",
        "ins",
        &[1, 0, 1, 0],
        &[
            Some(&133_i32.to_be_bytes()),
            Some("ação".as_bytes()),
            Some(&[1]),
            None,
        ],
        &[],
    );
    // A rolled-back write must stay invisible to the other session. Then
    // reuse the same prepared statement and key outside the transaction.
    write_frontend_frame(pg, b'Q', cstring_body("BEGIN")).await;
    assert_eq!(read_until_ready(pg).await.last(), Some(&(b'Z', vec![b'T'])));
    let frames = pg_execute(pg, insert.clone(), false, b"2CZ").await;
    assert_eq!(frames[2].1, b"T");
    write_frontend_frame(pg, b'Q', cstring_body("ROLLBACK")).await;
    assert_eq!(read_until_ready(pg).await.last(), Some(&(b'Z', vec![b'I'])));
    let rolled_back = native_query(native, 3, LOOKUP, &[Native::Int(133)]).await;
    assert!(rolled_back["result"]["records"]
        .as_array()
        .unwrap()
        .is_empty());
    pg_execute(pg, insert, false, b"2CZ").await;
    let result = native_query(native, 4, LOOKUP, &[Native::Int(133)]).await;
    let records = result["result"]["records"].as_array().unwrap();
    assert_eq!(records.len(), 1);
    let values = &records[0]["values"];
    assert_eq!(values["id"], 133);
    assert_eq!(values["title"], "ação");
    assert_eq!(values["active"], true);
    assert_eq!(values.get("score"), Some(&serde_json::Value::Null));
}

async fn redwire_write_pg_read(native: &mut DuplexStream, pg: &mut DuplexStream) {
    // Truncated RedWire request, followed by a valid write on the same session.
    let params = [
        Native::Int(255),
        Native::Text(String::new()),
        Native::Bool(false),
        Native::Int(-133),
    ];
    let mut truncated = encode_query_with_params(INSERT, &params).unwrap();
    truncated.pop();
    exchange(
        native,
        build_query_with_params_frame(5, truncated).unwrap(),
        MessageKind::Error,
    )
    .await;
    native_query(native, 6, INSERT, &params).await;

    write_frontend_frame(pg, b'P', parse_body("read", LOOKUP, &[23])).await;
    let invalid = bind_body("", "read", &[], &[Some(b"255")], &[1, 0]);
    let frames = pg_execute(pg, invalid, true, b"1EZ").await;
    assert_eq!(error_response_field(&frames[1].1, b'C'), Some("08P01"));

    let text: [&[u8]; 4] = [b"255", b"", b"f", b"-133"];
    let binary: [&[u8]; 4] = [&255_i32.to_be_bytes(), b"", &[0], &(-133_i32).to_be_bytes()];
    for mask in 0..16 {
        let formats = [0, 1, 2, 3].map(|i| ((mask >> i) & 1) as i16);
        for (format, id) in [(0, text[0]), (1, binary[0])] {
            let bind = bind_body("", "read", &[format], &[Some(id)], &formats);
            let frames = pg_execute(pg, bind, true, b"2TDCZ").await;
            let columns = decode_row_description(&frames[1].1);
            assert_eq!(
                columns.iter().map(|c| c.0.as_str()).collect::<Vec<_>>(),
                ["id", "title", "active", "score"]
            );
            let cells = decode_data_row(&frames[2].1);
            assert_eq!(cells.len(), 4);
            let mut pos = 2;
            for (i, (name, oid)) in columns.iter().enumerate() {
                pos += name.len() + 1 + 18;
                assert_eq!(&frames[1].1[pos - 2..pos], &formats[i].to_be_bytes());
                if mask != 0 {
                    assert_eq!(*oid, [23, 25, 16, 23][i]);
                }
                let expected = if formats[i] == 0 { text[i] } else { binary[i] };
                assert_eq!(cells[i].as_deref(), Some(expected), "mask {mask}, {name}");
            }
        }
    }
}

#[tokio::test]
async fn partial_parameter_payloads_cannot_become_valid_shorter_writes() {
    use reddb_wire::query_with_params::decode_query_with_params_request;

    let pg = bind_body(
        "",
        "s",
        &[1, 0, 1, 0],
        &[
            Some(&133_i32.to_be_bytes()),
            Some("ação".as_bytes()),
            Some(&[1]),
            None,
        ],
        &[],
    );
    // Recompute the outer length to exercise the inner field boundaries.
    for end in 0..=pg.len() {
        let mut packet = Vec::new();
        write_frontend_frame(&mut packet, b'B', pg[..end].to_vec()).await;
        let result = read_frame(&mut packet.as_slice()).await;
        assert_eq!(result.is_ok(), end == pg.len(), "Bind at byte {end}");
    }
    let native = encode_query_with_params(
        INSERT,
        &[
            Native::Int(133),
            Native::Text("ação".into()),
            Native::Bool(true),
            Native::Null,
        ],
    )
    .unwrap();
    for end in 0..=native.len() {
        let result = decode_query_with_params_request(&native[..end]);
        assert_eq!(
            result.is_ok(),
            end == native.len(),
            "QueryWithParams at byte {end}"
        );
    }
}

#[tokio::test]
async fn bind_reads_every_mixed_input_format_without_reordering_or_losing_nulls() {
    let statement = PgPreparedStatement {
        metadata: None,
        plan: PgPlan {
            text: INSERT.into(),
            param_type_oids: [23, 25, 16, 23].into(),
            sql: INSERT.to_owned(),
            prepared_id: None,
            result_columns: None,
            conflict_columns: None,
            ddl_epoch: 0,
        },
    };
    let text: [&[u8]; 4] = [b"133", "ação".as_bytes(), b"true", b"-2147483648"];
    let binary: [&[u8]; 4] = [
        &133_i32.to_be_bytes(),
        "ação".as_bytes(),
        &[1],
        &i32::MIN.to_be_bytes(),
    ];
    for mask in 0..16 {
        let formats = [0, 1, 2, 3].map(|i| ((mask >> i) & 1) as i16);
        for nulls in 0..16 {
            let fields = [0, 1, 2, 3].map(|i| {
                let bytes = if formats[i] == 0 { text[i] } else { binary[i] };
                (nulls & (1 << i) == 0).then_some(bytes)
            });
            let mut packet = Vec::new();
            write_frontend_frame(
                &mut packet,
                b'B',
                bind_body("", "s", &formats, &fields, &[]),
            )
            .await;
            let FrontendMessage::Bind(bind) = read_frame(&mut packet.as_slice()).await.unwrap()
            else {
                panic!("expected Bind");
            };
            let actual = bind_pg_params(&statement, &bind).unwrap();
            let mut expected = [
                ParamValue::Int64(133),
                ParamValue::Text("ação".into()),
                ParamValue::Bool(true),
                ParamValue::Int64(i64::from(i32::MIN)),
            ];
            for (i, param) in expected.iter_mut().enumerate() {
                if nulls & (1 << i) != 0 {
                    *param = ParamValue::Null;
                }
            }
            assert_eq!(actual, expected, "formats {mask}, nulls {nulls}");
        }
    }
}
