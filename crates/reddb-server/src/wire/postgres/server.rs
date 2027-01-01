mod dispatch;
mod encode;
mod extended;
mod rewrite;
mod sqlstate;
mod transport;

pub use transport::{start_pg_wire_listener, start_pg_wire_listener_on, PgWireConfig};

pub(super) use encode::{emit_result_data_rows_range, emit_result_row_description, send_error};
pub(super) use rewrite::pg_cast_type_oid;
pub(super) use transport::{execute_with_pg_auth_context, run_runtime_blocking, PgAuthContext};

pub(crate) use rewrite::{
    infer_pg_cast_param_type_oids, is_reddb_set, is_row_returning_query, parse_pg_bool_setting,
    pg_prepared_body, pg_query_body, pg_query_statements, pg_session_compat_command_tag,
    rewrite_pg_parameter_casts,
};
pub(crate) use sqlstate::classify_sqlstate;
pub(crate) use transport::password_from_message;

#[cfg(test)]
use super::protocol::{
    read_frame, read_startup, write_frame, write_raw_byte, BackendMessage, BindMessage,
    CloseMessage, ColumnDescriptor, DescribeMessage, DescribeTarget, ExecuteMessage,
    FrontendMessage, ParseMessage, PgWireError, StartupParams, TransactionStatus, PG_PROTOCOL_V3_2,
};
#[cfg(test)]
use super::session::{Session, Sessions, SESSION};
#[cfg(test)]
use super::types::PgOid;
#[cfg(test)]
use crate::auth::Role;
#[cfg(test)]
use crate::runtime::query_request::ParamValue;
#[cfg(test)]
use crate::runtime::RedDBRuntime;
#[cfg(test)]
use crate::storage::query::unified::UnifiedRecord;
#[cfg(test)]
use encode::emit_success_result;
#[cfg(test)]
use extended::{
    bind_pg_params, ExecutionResponseWriter, PgCtx, PgPlan, PgPreparedStatement, PgState,
};
#[cfg(test)]
use reddb_types::Value;
#[cfg(test)]
use rewrite::pg_scalar_select_param_index;
#[cfg(test)]
use std::sync::{Arc, Mutex};
#[cfg(test)]
use transport::handle_connection;
#[cfg(test)]
mod tests {
    mod redwire_parity;
    use super::*;
    use crate::api::RedDBOptions;
    use crate::auth::{AuthConfig, AuthStore, UserAttributes, UserId};
    use crate::runtime::RuntimeQueryResult;
    use crate::storage::query::unified::UnifiedResult;
    use reddb_rql::modes::QueryMode;
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
    type PgFrame = (u8, Vec<u8>);
    struct PgClient {
        io: tokio::io::DuplexStream,
        task: tokio::task::JoinHandle<Result<(), PgWireError>>,
    }
    impl PgClient {
        async fn connect(rt: &Arc<RedDBRuntime>) -> Self {
            Self::connect_with(
                rt,
                &[("user", "reddb")],
                Default::default(),
                Default::default(),
                64 * 1024,
            )
            .await
            .0
        }
        async fn connect_params(
            rt: &Arc<RedDBRuntime>,
            params: &[(&str, &str)],
        ) -> (Self, Vec<PgFrame>) {
            Self::connect_with(
                rt,
                params,
                Default::default(),
                Default::default(),
                64 * 1024,
            )
            .await
        }
        async fn connect_with(
            rt: &Arc<RedDBRuntime>,
            params: &[(&str, &str)],
            cfg: PgWireConfig,
            sessions: Arc<Mutex<Sessions>>,
            buf: usize,
        ) -> (Self, Vec<PgFrame>) {
            let (server, mut io) = tokio::io::duplex(buf);
            let task = tokio::spawn(handle_connection(
                server,
                Arc::clone(rt),
                Arc::new(cfg),
                None,
                sessions,
            ));
            write_startup_params(&mut io, params).await;
            let startup = read_until_ready(&mut io).await;
            (Self { io, task }, startup)
        }
        async fn connect_auth(
            rt: &Arc<RedDBRuntime>,
            params: &[(&str, &str)],
            pass: &str,
            peer: Option<std::net::IpAddr>,
        ) -> (Self, Vec<PgFrame>) {
            let (server, mut io) = tokio::io::duplex(64 * 1024);
            let task = tokio::spawn(crate::wire::admission::with_connection_peer(
                peer,
                handle_connection(
                    server,
                    Arc::clone(rt),
                    Default::default(),
                    None,
                    Default::default(),
                ),
            ));
            write_startup_params(&mut io, params).await;
            let (tag, body) = read_backend_frame(&mut io).await;
            assert_eq!(tag, b'R');
            assert_eq!(i32::from_be_bytes(body[..4].try_into().unwrap()), 3);
            write_frontend_frame(&mut io, b'p', cstring_body(pass)).await;
            let startup = read_until_ready(&mut io).await;
            (Self { io, task }, startup)
        }
        async fn q(&mut self, sql: &str) -> Vec<PgFrame> {
            write_frontend_frame(&mut self.io, b'Q', cstring_body(sql)).await;
            read_until_ready(&mut self.io).await
        }
        async fn ok_q(&mut self, sql: &str) -> Vec<PgFrame> {
            let f = self.q(sql).await;
            assert!(!has_tag(&f, b'E'), "{sql}: {f:?}");
            f
        }
        async fn err_q(&mut self, sql: &str, code: &str) -> Vec<PgFrame> {
            let f = self.q(sql).await;
            assert_eq!(err_code(&f), Some(code), "{sql}");
            f
        }
        async fn send(&mut self, tag: u8, body: Vec<u8>) {
            write_frontend_frame(&mut self.io, tag, body).await;
        }
        async fn frame(&mut self) -> PgFrame {
            read_backend_frame(&mut self.io).await
        }
        async fn ready(&mut self) -> Vec<PgFrame> {
            read_until_ready(&mut self.io).await
        }
        async fn ex(&mut self, frames: Vec<PgFrame>) -> (String, Vec<PgFrame>) {
            exchange(&mut self.io, frames).await
        }
        async fn ex_tags(&mut self, frames: Vec<PgFrame>, want: &str) -> Vec<PgFrame> {
            let (tags, ans) = self.ex(frames).await;
            assert_eq!(tags, want);
            ans
        }
        async fn ex_err(
            &mut self,
            frames: Vec<PgFrame>,
            want_tags: &str,
            code: &str,
        ) -> Vec<PgFrame> {
            let ans = self.ex_tags(frames, want_tags).await;
            assert_eq!(err_code(&ans), Some(code));
            ans
        }
        async fn close(mut self) {
            self.send(b'X', Vec::new()).await;
            self.task.await.unwrap().unwrap();
        }
        async fn drop_wait(self) {
            drop(self.io);
            self.task.await.unwrap().unwrap();
        }
    }
    fn pf(s: &str, q: &str, oids: &[u32]) -> PgFrame {
        (b'P', parse_body(s, q, oids))
    }
    fn bf(p: &str, s: &str, params: &[Option<&[u8]>]) -> PgFrame {
        (b'B', bind_body(p, s, &[], params, &[]))
    }
    fn df(t: u8, n: &str) -> PgFrame {
        (b'D', describe_body(t, n))
    }
    fn ef(p: &str, max: u32) -> PgFrame {
        (b'E', execute_body(p, max))
    }
    fn qf(sql: &str) -> PgFrame {
        (b'Q', cstring_body(sql))
    }
    fn tags_of(frames: &[PgFrame]) -> String {
        frames.iter().map(|(t, _)| char::from(*t)).collect()
    }
    fn err_field(frames: &[PgFrame], field: u8) -> Option<&str> {
        frames
            .iter()
            .find(|(t, _)| *t == b'E')
            .and_then(|(_, b)| error_response_field(b, field))
    }
    fn err_code(frames: &[PgFrame]) -> Option<&str> {
        err_field(frames, b'C')
    }
    fn has_tag(frames: &[PgFrame], want: u8) -> bool {
        frames.iter().any(|(t, _)| *t == want)
    }
    fn has_param(frames: &[PgFrame], kv: &[u8]) -> bool {
        frames.iter().any(|(t, b)| *t == b'S' && b.as_slice() == kv)
    }
    fn col_names(body: &[u8]) -> Vec<String> {
        decode_row_description(body)
            .into_iter()
            .map(|(n, _)| n)
            .collect()
    }
    fn row_of(frames: &[PgFrame]) -> Vec<Option<Vec<u8>>> {
        decode_data_row(&frames.iter().find(|(t, _)| *t == b'D').unwrap().1)
    }
    fn cols_of(frames: &[PgFrame]) -> Vec<String> {
        col_names(&frames.iter().find(|(t, _)| *t == b'T').unwrap().1)
    }
    fn strict_auth(user: &str, pass: &str, role: Role) -> Arc<AuthStore> {
        let auth = Arc::new(AuthStore::new(AuthConfig::strict()));
        auth.create_user(user, pass, role).unwrap();
        auth
    }
    fn attach_policy(auth: &AuthStore, user: &str, id: &str, json: &str) {
        auth.put_policy(crate::auth::policies::Policy::from_json_str(json).unwrap())
            .unwrap();
        auth.attach_policy(
            crate::auth::store::PrincipalRef::User(UserId::platform(user)),
            id,
        )
        .unwrap();
    }
    fn pbe(stmt: &str, sql: &str, oids: &[u32], params: &[Option<&[u8]>]) -> Vec<PgFrame> {
        vec![pf(stmt, sql, oids), bf("", stmt, params), ef("", 0)]
    }
    #[test]
    fn a_broken_rule_has_the_code_of_postgresql() {
        let rt = session_runtime(&[
            "CREATE TABLE pk (id INTEGER PRIMARY KEY, v INTEGER)",
            "CREATE TABLE con (id INTEGER UNIQUE, v INTEGER)",
            "CREATE TABLE bt (id INTEGER, v INTEGER)",
            "CREATE UNIQUE INDEX bt_id ON bt (id) USING BTREE",
            "CREATE TABLE ha (id INTEGER, v INTEGER)",
            "CREATE UNIQUE INDEX ha_id ON ha (id) USING HASH",
            "CREATE TABLE twice (id INTEGER, v INTEGER)",
            "INSERT INTO twice (id, v) VALUES (1, 1), (1, 2)",
            "CREATE TABLE filled (id INTEGER, v INTEGER NOT NULL CHECK (v > 0))",
            "INSERT INTO filled (id, v) VALUES (1, 1)",
            "CREATE TABLE child (id INTEGER, p INTEGER, FOREIGN KEY (p) REFERENCES pk (id))",
            "CREATE TABLE gaps (id INTEGER, v INTEGER)",
            "INSERT INTO gaps (id) VALUES (1)",
        ]);
        let check = |sql: &str, code: &str| {
            let err = rt.execute_query(sql).expect_err(sql).to_string();
            assert_eq!(classify_sqlstate(&err), code);
        };
        for (sql, code) in [
            ("CREATE UNIQUE INDEX t ON twice (id) USING BTREE", "23505"),
            ("CREATE UNIQUE INDEX t ON twice (id) USING HASH", "23505"),
            ("INSERT INTO filled (id) VALUES (2)", "23502"),
            ("INSERT INTO filled (id, v) VALUES (2, NULL)", "23502"),
            ("UPDATE filled SET v = NULL WHERE id = 1", "23502"),
            ("INSERT INTO pk (id, v) VALUES (NULL, 1)", "23502"),
            ("INSERT INTO pk (v) VALUES (1)", "23502"),
            ("INSERT INTO child (id, p) VALUES (1, 77)", "23503"),
            ("INSERT INTO filled (id, v) VALUES (2, -1)", "23514"),
            ("UPDATE filled SET v = -1 WHERE id = 1", "23514"),
            ("ALTER TABLE gaps ALTER COLUMN v SET NOT NULL", "23502"),
            ("ALTER TABLE gaps ADD COLUMN w INTEGER NOT NULL", "23502"),
        ] {
            check(sql, code);
        }
        for table in ["pk", "con", "bt", "ha"] {
            rt.exec(&format!(
                "INSERT INTO {table} (id, v) VALUES (1, 1), (2, 2)"
            ));
            for sql in [
                format!("INSERT INTO {table} (id, v) VALUES (1, 5)"),
                format!("INSERT INTO {table} (id, v) VALUES (5, 5), (1, 5)"),
                format!("INSERT INTO {table} (id, v) VALUES (6, 5), (6, 5)"),
                format!("INSERT INTO {table} (id, v) SELECT id, v FROM twice"),
                format!("UPDATE {table} SET id = 1 WHERE id = 2"),
            ] {
                check(&sql, "23505");
            }
        }
    }
    #[test]
    fn mistakes_in_definitions_name_their_reason_and_code() {
        let rt = session_runtime(&[
            "CREATE TABLE t (id INTEGER)",
            "CREATE VIEW v AS SELECT id FROM t",
            "CREATE SCHEMA s",
            "CREATE SEQUENCE q",
        ]);
        for (sql, code, reason) in [
            (
                "CREATE VIEW v AS SELECT id FROM t",
                "42P07",
                "view v already exists",
            ),
            ("DROP VIEW nothing", "42P01", "view nothing does not exist"),
            (
                "REFRESH MATERIALIZED VIEW nothing",
                "42P01",
                "view nothing does not exist",
            ),
            (
                "REFRESH MATERIALIZED VIEW v",
                "0A000",
                "view v is not materialized",
            ),
            ("CREATE SCHEMA s", "42P06", "schema s already exists"),
            (
                "DROP SCHEMA nothing",
                "3F000",
                "schema nothing does not exist",
            ),
            ("CREATE SEQUENCE q", "42P07", "sequence q already exists"),
            (
                "DROP SEQUENCE nothing",
                "42P01",
                "sequence nothing does not exist",
            ),
            (
                "DROP POLICY nothing ON t",
                "42704",
                "policy nothing on t does not exist",
            ),
            (
                "CREATE SERVER f FOREIGN DATA WRAPPER nothing",
                "42704",
                "FDW wrapper 'nothing' is not registered",
            ),
            (
                "CREATE SERVER f FOREIGN DATA WRAPPER csv",
                "HV002",
                "FDW option 'base_path' is required",
            ),
            (
                "DROP SERVER nothing",
                "42704",
                "server nothing does not exist",
            ),
            (
                "CREATE FOREIGN TABLE f (id INTEGER) SERVER nothing",
                "42704",
                "server 'nothing'",
            ),
            (
                "DROP FOREIGN TABLE nothing",
                "42704",
                "foreign table nothing does not exist",
            ),
        ] {
            let err = rt.execute_query(sql).expect_err(sql);
            assert!(crate::api::client_facing_message(&err).contains(reason));
            assert_eq!(classify_sqlstate(&err.to_string()), code);
        }
        assert_eq!(
            classify_sqlstate("query error: savepoint nothing does not exist"),
            "3B001"
        );
    }
    #[test]
    fn stored_write_error_does_not_invite_a_repeat() {
        for detail in ["observed=0 required=1", "serialization conflict:"] {
            let error = crate::api::RedDBError::CommitUncertain {
                lsn: 7,
                detail: detail.to_string(),
            };
            assert_eq!(classify_sqlstate(&error.to_string()), "XX000");
        }
    }
    #[tokio::test]
    async fn dex_statement_description_precedes_empty_execute() {
        let rt = session_runtime(&["CREATE TABLE connector (id TEXT PRIMARY KEY, config BYTEA)"]);
        let mut pg = PgClient::connect(&rt).await;
        let q = "SELECT id, config FROM connector WHERE id = $1;";
        pg.ex_tags(vec![pf("", q, &[]), df(b'S', "")], "1tTZ").await;
        pg.ex_tags(run_statement("", &[Some(b"local")]), "2CZ")
            .await;
        pg.close().await;
    }
    #[test]
    fn prepared_body_preserves_literals_and_rejects_multiple_commands() {
        let sql = "insert into migrations (num, at) values ($1, now())";
        assert_eq!(pg_prepared_body(&format!("{sql};")).unwrap(), sql);
        assert_eq!(
            pg_prepared_body(" /* prefix */ select ';' ; -- trailing").unwrap(),
            "select ';'"
        );
        assert_eq!(pg_prepared_body("select 'é;é'").unwrap(), "select 'é;é'");
        assert!(pg_prepared_body("select 1; select 2;").is_err());
        assert!(pg_prepared_body("/* open").is_err());
    }
    #[tokio::test]
    async fn writes_wait_for_the_commit_policy_in_both_query_protocols() {
        if crate::ran_with_test_env(&[
            ("RED_PRIMARY_COMMIT_POLICY", "ack_n=1"),
            ("RED_REPLICATION_ACK_TIMEOUT_MS", "1"),
        ]) {
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let rt = Arc::new(
            RedDBRuntime::with_options(
                RedDBOptions::persistent(dir.path().join("data.rdb"))
                    .with_replication(crate::replication::ReplicationConfig::primary()),
            )
            .unwrap(),
        );
        rt.exec("CREATE TABLE waits (id INTEGER)");
        let mut pg = PgClient::connect(&rt).await;
        let waits = |sql: &str| {
            sql.starts_with("COMMIT") || sql.starts_with("DELETE") || sql.contains("alone")
        };
        for extended in [false, true] {
            for sql in [
                "INSERT INTO waits (id) VALUES (1) /* alone */",
                "BEGIN",
                "INSERT INTO waits (id) VALUES (2)",
                "SELECT id FROM waits",
                "COMMIT",
                "DELETE FROM waits WHERE id = 2",
                "SELECT id FROM waits",
            ] {
                let frames = if extended {
                    pg.ex(pbe("", sql, &[], &[])).await.1
                } else {
                    pg.q(sql).await
                };
                let error = err_field(&frames, b'M');
                assert_eq!(error.is_some(), waits(sql));
                if let Some(error) = error {
                    assert!(error.contains("is stored on this server"));
                }
                if sql == "COMMIT" {
                    assert_eq!(frames.last().unwrap().1, b"I");
                }
            }
        }
        pg.send(b'Q', cstring_body("COPY waits FROM STDIN")).await;
        assert_eq!(pg.frame().await.0, b'G');
        pg.send(b'd', b"7\n8\n".to_vec()).await;
        pg.send(b'c', Vec::new()).await;
        let frames = pg.ready().await;
        assert_eq!(frames[0].0, b'E');
        assert!(err_field(&frames, b'M')
            .unwrap()
            .contains("is stored on this server"));
        assert_eq!(rt.exec("SELECT id FROM waits").result.records.len(), 4);
        pg.close().await;
    }
    #[tokio::test]
    async fn pg_temporary_tables_shadow_and_disappear_with_the_connection() {
        async fn ok(pg: &mut PgClient, sql: &str) -> Vec<PgFrame> {
            let mut f = pg.ok_q(sql).await;
            assert_eq!(f.pop().unwrap().0, b'Z');
            f
        }
        fn row(frames: &[PgFrame], expected: u8) {
            let rows: Vec<_> = frames.iter().filter(|(t, _)| *t == b'D').collect();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].1, [0, 1, 0, 0, 0, 1, expected]);
        }
        let rt = session_runtime(&[
            "CREATE TABLE shared_name (n INT)",
            "CREATE TABLE persistent_only (n INT)",
            "INSERT INTO shared_name (n) VALUES (7)",
        ]);
        let (mut a, mut b) = (PgClient::connect(&rt).await, PgClient::connect(&rt).await);
        let f = ok(&mut a, "CREATE TEMP TABLE shared_name (n INT)").await;
        assert!(f.iter().any(|(t, b)| *t == b'C' && b == b"CREATE TABLE\0"));
        ok(&mut a, "INSERT INTO SHARED_NAME VALUES (1)").await;
        row(&ok(&mut b, "SELECT n FROM shared_name").await, b'7');
        ok(
            &mut b,
            "CREATE TEMPORARY TABLE IF NOT EXISTS shared_name (n INT)",
        )
        .await;
        ok(&mut b, "INSERT INTO shared_name VALUES (2)").await;
        row(&ok(&mut a, "SELECT * FROM SHARED_NAME").await, b'1');
        row(&ok(&mut b, "SELECT n FROM shared_name").await, b'2');
        for (sql, tag, check_sql, val) in [
            (
                "CREATE TEMP TABLE copied AS SELECT * FROM shared_name",
                b"SELECT 1\0".as_slice(),
                Some("SELECT n FROM copied"),
                b'1',
            ),
            (
                "CREATE TEMP TABLE empty_copy AS SELECT n + 1 AS next_n FROM persistent_only",
                b"SELECT 0\0",
                None,
                0,
            ),
            (
                "CREATE TEMP TABLE IF NOT EXISTS copied AS SELECT 1 / 0 AS n",
                b"CREATE TABLE AS\0",
                Some("SELECT n FROM copied"),
                b'1',
            ),
            (
                "CREATE TEMP TABLE typed_null AS SELECT NULL::INT AS n;",
                b"SELECT 1\0",
                None,
                0,
            ),
        ] {
            assert_eq!(ok(&mut a, sql).await, vec![(b'C', tag.to_vec())]);
            if let Some(q) = check_sql {
                row(&ok(&mut a, q).await, val);
            } else if sql.contains("empty_copy") {
                ok(&mut a, "INSERT INTO empty_copy VALUES (4)").await;
                row(&ok(&mut a, "SELECT next_n + 1 FROM empty_copy").await, b'5');
            }
        }
        for sql in [
            "COPY shared_name FROM STDIN WITH (FORMAT csv)",
            "SELECT a.n FROM shared_name a JOIN persistent_only b ON a.n=b.n",
            "SELECT n FROM persistent_only ORDER BY (SELECT n FROM shared_name)",
        ] {
            assert_eq!(tags_of(&a.err_q(sql, "0A000").await), "EZ");
        }
        ok(&mut a, "BEGIN").await;
        let f = a.err_q("INSERT INTO shared_name VALUES (9)", "0A000").await;
        assert_eq!(tags_of(&f), "EZ");
        ok(&mut a, "ROLLBACK").await;
        row(&ok(&mut a, "SELECT n FROM shared_name").await, b'1');
        ok(&mut a, "DROP TABLE shared_name").await;
        row(&ok(&mut a, "SELECT n FROM shared_name").await, b'7');
        b.drop_wait().await;
        let mut c = PgClient::connect(&rt).await;
        row(&ok(&mut c, "SELECT n FROM shared_name").await, b'7');
        a.drop_wait().await;
        c.drop_wait().await;
    }
    #[tokio::test]
    async fn pg_transactions_are_session_scoped_and_report_failed_state() {
        let rt = session_runtime(&["CREATE TABLE session_tx (id INT)"]);
        let sessions = Arc::new(Mutex::new(Sessions::default()));
        let mut a = PgClient::connect_with(
            &rt,
            &[("user", "reddb")],
            Default::default(),
            sessions.clone(),
            8192,
        )
        .await
        .0;
        let mut b = PgClient::connect_with(
            &rt,
            &[("user", "reddb")],
            Default::default(),
            sessions,
            8192,
        )
        .await
        .0;
        async fn q(pg: &mut PgClient, sql: &str, status: u8) -> Vec<PgFrame> {
            let f = pg.q(sql).await;
            assert_eq!(f.last().unwrap(), &(b'Z', vec![status]));
            f
        }
        for c in [&mut a, &mut b] {
            assert_eq!(q(c, "BEGIN", b'T').await[0].0, b'C');
        }
        q(&mut a, "SAVEPOINT here", b'T').await;
        q(&mut a, "SELECT * FROM absent_table", b'E').await;
        assert_eq!(err_code(&q(&mut a, "SELECT 1", b'E').await), Some("25P02"));
        q(&mut a, "ROLLBACK TO SAVEPOINT here", b'T').await;
        q(&mut a, "INSERT INTO session_tx (id) VALUES (7)", b'T').await;
        q(&mut a, "ROLLBACK TO here", b'T').await;
        assert!(!has_tag(
            &q(&mut a, "SELECT id FROM session_tx", b'T').await,
            b'D'
        ));
        q(&mut a, "RELEASE SAVEPOINT here", b'T').await;
        q(&mut a, "INSERT INTO session_tx (id) VALUES (9)", b'T').await;
        a.drop_wait().await;
        q(&mut b, "ROLLBACK", b'I').await;
        assert!(!has_tag(
            &q(&mut b, "SELECT id FROM session_tx", b'I').await,
            b'D'
        ));
        b.drop_wait().await;
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn negotiated_backend_key_cancels_only_the_running_query() {
        use super::super::protocol::PG_CANCEL_REQUEST;
        use std::time::Duration;
        let rt = session_runtime(&[
            "CREATE TABLE cancel_test (id INT)",
            "INSERT INTO cancel_test (id) VALUES (1)",
        ]);
        let config = Arc::new(PgWireConfig::default());
        let sessions = Arc::new(Mutex::new(Sessions::default()));
        let (io, mut client) = tokio::io::duplex(4096);
        let server = tokio::spawn(handle_connection(
            io,
            rt.clone(),
            config.clone(),
            None,
            sessions.clone(),
        ));
        write_startup_version(
            &mut client,
            PG_PROTOCOL_V3_2 + 1,
            &[("user", "reddb"), ("_pq_.extra", "1")],
        )
        .await;
        let frames = read_until_ready(&mut client).await;
        assert_eq!(frames[0].0, b'v');
        assert_eq!(&frames[0].1[..4], &PG_PROTOCOL_V3_2.to_be_bytes());
        assert_eq!(&frames[0].1[4..], b"\0\0\0\x01_pq_.extra\0");
        let (_, key_data) = frames.iter().find(|(tag, _)| *tag == b'K').unwrap();
        assert_eq!(key_data.len(), 4 + 32);
        let cancel = |key: Vec<u8>| {
            let (io, mut out) = tokio::io::duplex(512);
            let handler = tokio::spawn(handle_connection(
                io,
                rt.clone(),
                config.clone(),
                None,
                sessions.clone(),
            ));
            async move {
                out.write_u32(8 + key.len() as u32).await.unwrap();
                out.write_u32(PG_CANCEL_REQUEST).await.unwrap();
                out.write_all(&key).await.unwrap();
                assert_eq!(out.read(&mut [0u8]).await.unwrap(), 0);
                handler.await.unwrap().unwrap();
            }
        };
        cancel(key_data.clone()).await;
        let (started, wait) = tokio::sync::oneshot::channel();
        let started = Mutex::new(Some(started));
        let (release, resume) = std::sync::mpsc::channel();
        let resume = Mutex::new(resume);
        rt.index_store_ref()
            .set_mutation_test_hook(Some(Arc::new(move |table, _| {
                if table == "cancel_test" {
                    if let Some(sender) = started.lock().unwrap().take() {
                        sender.send(()).unwrap();
                        resume
                            .lock()
                            .unwrap()
                            .recv_timeout(Duration::from_secs(10))
                            .unwrap();
                    }
                }
            })));
        write_frontend_frame(
            &mut client,
            b'Q',
            cstring_body("DELETE FROM cancel_test WHERE id = 1"),
        )
        .await;
        tokio::time::timeout(Duration::from_secs(10), wait)
            .await
            .unwrap()
            .unwrap();
        cancel(key_data.clone()).await;
        release.send(()).unwrap();
        let frames = read_until_ready(&mut client).await;
        assert_eq!(frames[0].0, b'E');
        assert_eq!(err_code(&frames), Some("57014"));
        write_frontend_frame(
            &mut client,
            b'Q',
            cstring_body("SELECT id FROM cancel_test"),
        )
        .await;
        let frames = read_until_ready(&mut client).await;
        assert!(frames.iter().any(|(t, d)| *t == b'D' && d.ends_with(b"1")));
        drop(client);
        server.await.unwrap().unwrap();
    }
    async fn expect_auth_err(
        runtime: Arc<RedDBRuntime>,
        config: PgWireConfig,
        username: &str,
        password: Option<&str>,
        code: &str,
    ) {
        let (server_io, mut client_io) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(handle_connection(
            server_io,
            runtime,
            Arc::new(config),
            None,
            Default::default(),
        ));
        write_startup_params(&mut client_io, &[("user", username)]).await;
        if let Some(password) = password {
            let (tag, body) = read_backend_frame(&mut client_io).await;
            assert_eq!(tag, b'R');
            assert_eq!(i32::from_be_bytes(body[..4].try_into().unwrap()), 3);
            write_frontend_frame(&mut client_io, b'p', cstring_body(password)).await;
        }
        let (tag, body) = read_backend_frame(&mut client_io).await;
        assert_eq!(tag, b'E');
        assert_eq!(error_response_field(&body, b'C'), Some(code));
        assert_eq!(client_io.read(&mut [0u8; 1]).await.unwrap(), 0);
        server.await.unwrap().unwrap();
    }
    async fn assert_pg_password_rejected(auth: Arc<AuthStore>, username: &str, password: &str) {
        let runtime = Arc::new(RedDBRuntime::mem());
        runtime.set_auth_store(auth);
        expect_auth_err(
            runtime,
            Default::default(),
            username,
            Some(password),
            "28P01",
        )
        .await;
    }
    #[tokio::test]
    async fn response_writer_releases_execution_slot_before_socket_write() {
        let runtime = RedDBRuntime::mem();
        runtime.configure_execution_admission(1, 0, 100);
        let admission = runtime.execution_admission();
        let permit = admission.acquire().await.unwrap();
        assert_eq!(admission.active(), 1);
        let (mut server_io, mut client_io) = tokio::io::duplex(64);
        let mut writer = ExecutionResponseWriter::new(&mut server_io, Some(permit));
        writer.write_all(b"ok").await.unwrap();
        assert_eq!(admission.active(), 0);
        let mut received = [0_u8; 2];
        client_io.read_exact(&mut received).await.unwrap();
        assert_eq!(&received, b"ok");
    }
    #[tokio::test]
    async fn enabled_auth_store_rejects_bad_pgwire_password_with_28p01() {
        assert_pg_password_rejected(
            strict_auth("alice", "secret", Role::Write),
            "alice",
            "wrong",
        )
        .await;
    }
    async fn pg_scram_bad_proof(
        runtime: Arc<RedDBRuntime>,
        peer: std::net::IpAddr,
        username: &str,
    ) -> (bool, String) {
        let cfg = Arc::new(PgWireConfig {
            scram_auth: true,
            ..Default::default()
        });
        let (server_io, mut client_io) = tokio::io::duplex(64 * 1024);
        let server = tokio::spawn(crate::wire::admission::with_connection_peer(
            Some(peer),
            async move {
                let _ = handle_connection(server_io, runtime, cfg, None, Default::default()).await;
            },
        ));
        write_startup_params(&mut client_io, &[("user", username)]).await;
        let (tag, body) = read_backend_frame(&mut client_io).await;
        if tag == b'E' {
            server.await.unwrap();
            return (
                false,
                error_response_field(&body, b'C').unwrap().to_string(),
            );
        }
        assert_eq!(tag, b'R');
        assert_eq!(i32::from_be_bytes(body[..4].try_into().unwrap()), 10);
        let first = b"n,,n=,r=clientnonce";
        let mut initial = b"SCRAM-SHA-256\0".to_vec();
        initial.extend_from_slice(&(first.len() as i32).to_be_bytes());
        initial.extend_from_slice(first);
        write_frontend_frame(&mut client_io, b'p', initial).await;
        let (tag, body) = read_backend_frame(&mut client_io).await;
        assert_eq!(tag, b'R');
        assert_eq!(i32::from_be_bytes(body[..4].try_into().unwrap()), 11);
        let nonce = std::str::from_utf8(&body[4..])
            .unwrap()
            .split(',')
            .find_map(|a| a.strip_prefix("r="))
            .unwrap();
        let proof = reddb_types::encoding::base64_encode(&[0; 32]);
        write_frontend_frame(
            &mut client_io,
            b'p',
            format!("c=biws,r={nonce},p={proof}").into_bytes(),
        )
        .await;
        let (tag, body) = read_backend_frame(&mut client_io).await;
        assert_eq!(tag, b'E');
        server.await.unwrap();
        (true, error_response_field(&body, b'C').unwrap().to_string())
    }
    #[tokio::test]
    async fn pgwire_scram_failures_are_guarded_before_the_sasl_exchange() {
        use crate::auth::login_guard::{
            AccountGuardConfig, LoginGuard, LoginGuardConfig, SourceBanConfig,
        };
        let auth = strict_auth("alice", "secret", Role::Write);
        let runtime = Arc::new(RedDBRuntime::mem());
        runtime.set_auth_store(auth.clone());
        let sixty = std::time::Duration::from_secs(60);
        auth.set_login_guard(LoginGuard::new(LoginGuardConfig {
            source: SourceBanConfig {
                enabled: true,
                max_retry: 2,
                ..Default::default()
            },
            account: AccountGuardConfig {
                delay_threshold: 1,
                min_delay: sixty,
                max_delay: sixty,
                ..Default::default()
            },
            ..Default::default()
        }));
        let (attacker, other): (std::net::IpAddr, std::net::IpAddr) = (
            "203.0.113.5".parse().unwrap(),
            "203.0.113.6".parse().unwrap(),
        );
        for (peer, user, saw_sasl, code) in [
            (attacker, "alice", true, "28P01"),
            (attacker, "alice", false, "53400"),
            (other, "alice", true, "28P01"),
            (attacker, "nobody", true, "28P01"),
            (attacker, "carol", false, "53400"),
            (other, "carol", true, "28P01"),
        ] {
            assert_eq!(
                pg_scram_bad_proof(runtime.clone(), peer, user).await,
                (saw_sasl, code.to_string())
            );
        }
    }
    #[tokio::test]
    async fn pgwire_cleartext_delay_refuses_before_the_hash() {
        use crate::auth::login_guard::{
            AccountDelayMode, AccountGuardConfig, LoginGuard, LoginGuardConfig,
        };
        let auth = strict_auth("alice", "secret", Role::Write);
        let runtime = Arc::new(RedDBRuntime::mem());
        runtime.set_auth_store(auth.clone());
        let sixty = std::time::Duration::from_secs(60);
        auth.set_login_guard(LoginGuard::new(LoginGuardConfig {
            account: AccountGuardConfig {
                delay_mode: AccountDelayMode::On,
                delay_threshold: 1,
                min_delay: sixty,
                max_delay: sixty,
                ..Default::default()
            },
            ..Default::default()
        }));
        expect_auth_err(
            runtime.clone(),
            Default::default(),
            "alice",
            Some("wrong"),
            "28P01",
        )
        .await;
        let hashes = auth.password_verification_count();
        expect_auth_err(
            runtime,
            Default::default(),
            "alice",
            Some("secret"),
            "53400",
        )
        .await;
        assert_eq!(auth.password_verification_count(), hashes);
    }
    #[tokio::test]
    async fn pgwire_rejects_expired_accounts() {
        let auth = strict_auth("alice", "secret", Role::Write);
        auth.set_user_attributes(
            &UserId::platform("alice"),
            UserAttributes {
                valid_until: Some(1),
                ..Default::default()
            },
        )
        .unwrap();
        assert_pg_password_rejected(auth, "alice", "secret").await;
    }
    #[tokio::test]
    async fn pgwire_rejects_accounts_at_connection_limit() {
        let auth = strict_auth("alice", "secret", Role::Write);
        let id = UserId::platform("alice");
        auth.set_user_attributes(
            &id,
            UserAttributes {
                connection_limit: Some(1),
                ..Default::default()
            },
        )
        .unwrap();
        let _held = auth.acquire_connection_lease(&id).unwrap();
        assert_pg_password_rejected(auth, "alice", "secret").await;
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn b172_pgwire_policies_use_the_connection_address() {
        let auth = strict_auth("alice", "secret", Role::Write);
        let rt = session_runtime(&[
            "CREATE TABLE b172 (id INT, note TEXT)",
            "INSERT INTO b172 (id, note) VALUES (1, 'canary')",
        ]);
        attach_policy(
            &auth,
            "alice",
            "net",
            r#"{"id":"net","version":1,"statements":[
            {"effect":"allow","actions":["*"],"resources":["*"]},
            {"effect":"deny","actions":["select"],"resources":["table:b172"],
             "condition":{"source_ip":["127.0.0.2"]}}]}"#,
        );
        rt.set_auth_store(auth);
        for (peer, allowed) in [
            (Some("127.0.0.1"), true),
            (Some("127.0.0.2"), false),
            (None, false),
            (Some("127.0.0.1"), true),
        ] {
            let (mut pg, _) = PgClient::connect_auth(
                &rt,
                &[("user", "alice")],
                "secret",
                peer.map(|ip| ip.parse().unwrap()),
            )
            .await;
            let seen = pg
                .q("SELECT note FROM b172")
                .await
                .iter()
                .any(|(_, b)| b.windows(6).any(|p| p == b"canary"));
            assert_eq!(seen, allowed);
            pg.close().await;
        }
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pgwire_closes_the_connections_of_a_changed_user() {
        let auth = Arc::new(AuthStore::new(AuthConfig::strict()));
        let rt = session_runtime(&["CREATE TABLE kept (id INT)"]);
        rt.set_auth_store(Arc::clone(&auth));
        let cases = crate::auth::store::LOGIN_ENDINGS
            .into_iter()
            .flat_map(|ending| [(ending, false), (ending, true)]);
        for ((name, end_login), in_tx) in cases {
            let _ = auth.delete_user("alice");
            auth.create_user("alice", "secret", Role::Write).unwrap();
            let (mut pg, _) =
                PgClient::connect_auth(&rt, &[("user", "alice")], "secret", None).await;
            if in_tx {
                for sql in ["BEGIN", "INSERT INTO kept (id) VALUES (1)"] {
                    pg.ok_q(sql).await;
                }
            }
            end_login(&auth);
            let (tag, body) = tokio::time::timeout(std::time::Duration::from_secs(30), pg.frame())
                .await
                .unwrap_or_else(|_| panic!("{name}"));
            assert_eq!(tag, b'E');
            assert!(String::from_utf8_lossy(&body).contains("57P01"));
            pg.task.await.unwrap().unwrap();
            assert!(rt.exec("SELECT id FROM kept").result.records.is_empty());
        }
    }
    #[tokio::test]
    async fn pgwire_password_auth_installs_statement_identity() {
        let rt = Arc::new(RedDBRuntime::mem());
        let auth = Arc::new(AuthStore::new(AuthConfig::strict()));
        auth.create_user_in_tenant(Some("acme"), "alice", "secret", Role::Write)
            .unwrap();
        rt.set_auth_store(auth);
        let (mut pg, _) = PgClient::connect_auth(
            &rt,
            &[("user", "alice"), ("tenant", "acme")],
            "secret",
            None,
        )
        .await;
        let frames = pg
            .q("SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_TENANT()")
            .await;
        assert_eq!(tags_of(&frames), "TDCZ");
        let cells = decode_data_row(&frames[1].1);
        assert_eq!(cells[0].as_deref(), Some(b"alice".as_slice()));
        assert_eq!(cells[1].as_deref(), Some(b"write".as_slice()));
        assert_eq!(cells[2].as_deref(), Some(b"acme".as_slice()));
        pg.close().await;
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn catalog_views_name_only_what_the_user_may_read() {
        const VIEWS: [(&str, &str); 6] = [
            ("pg_catalog.pg_tables", "shown"),
            ("information_schema.tables", "shown"),
            ("information_schema.columns", "shown_note"),
            ("pg_catalog.pg_indexes", "shown_index"),
            ("pg_catalog.pg_class", "shown_index"),
            ("pg_catalog.pg_attribute", "shown_note"),
        ];
        const HAS_COLUMN: &str = "SELECT count(*) FROM INFORMATION_SCHEMA.columns \
            WHERE table_schema = CURRENT_SCHEMA() AND table_name = $1 AND column_name = $2";
        let auth = strict_auth("reader", "secret", Role::Write);
        let rt = session_runtime(&[
            "CREATE TABLE shown (id INTEGER PRIMARY KEY, shown_note TEXT, denied_note TEXT)",
            "CREATE INDEX shown_index ON shown (shown_note) USING HASH",
            "CREATE TABLE hidden (id INTEGER PRIMARY KEY, hidden_note TEXT)",
            "CREATE INDEX hidden_index ON hidden (hidden_note) USING HASH",
            "CREATE POLICY every_row ON shown FOR SELECT USING (id > 0)",
            "ALTER TABLE shown ENABLE ROW LEVEL SECURITY",
        ]);
        for (user, role) in [("stranger", Role::Write), ("chief", Role::Admin)] {
            auth.create_user_in_tenant(Some("acme"), user, "secret", role)
                .unwrap();
        }
        attach_policy(
            &auth,
            "reader",
            "one-table",
            r#"{"id":"one-table","version":1,"statements":[
            {"effect":"allow","actions":["select"],"resources":["table:shown"]},
            {"effect":"deny","actions":["select"],"resources":["column:shown.denied_note"]}]}"#,
        );
        auth.set_enforcement_mode(crate::auth::enforcement_mode::PolicyEnforcementMode::PolicyOnly);
        rt.set_auth_store(auth);
        for (user, tenant, reads) in [
            ("reader", None, true),
            ("stranger", Some("acme"), false),
            ("chief", Some("acme"), false),
        ] {
            let mut startup = vec![("user", user)];
            startup.extend(tenant.map(|t| ("tenant", t)));
            let (mut pg, _) = PgClient::connect_auth(&rt, &startup, "secret", None).await;
            for extended in [false, true] {
                for (view, name) in VIEWS {
                    let seen =
                        read_as_text(&mut pg.io, &format!("SELECT * FROM {view}"), extended, &[])
                            .await;
                    let seen = seen.unwrap_or_else(|| panic!("{user}, {extended}, {view}"));
                    assert_eq!(seen.contains(name), reads);
                    assert!(!seen.contains("hidden"));
                    assert!(!seen.contains("denied_note"));
                }
                let seen = read_as_text(
                    &mut pg.io,
                    "SELECT nspname FROM pg_catalog.pg_namespace",
                    extended,
                    &[],
                )
                .await;
                assert!(seen.is_some_and(|s| s.contains("red")));
            }
            for (table, column, there) in [
                ("shown", "shown_note", reads),
                ("hidden", "hidden_note", false),
            ] {
                let seen = read_as_text(&mut pg.io, HAS_COLUMN, true, &[table, column]).await;
                assert_eq!(seen.as_deref(), Some(if there { "1" } else { "0" }));
            }
            pg.close().await;
        }
    }
    async fn read_as_text<S: AsyncRead + AsyncWrite + Unpin>(
        client: &mut S,
        sql: &str,
        extended: bool,
        params: &[&str],
    ) -> Option<String> {
        if extended {
            let params: Vec<_> = params.iter().map(|v| Some(v.as_bytes())).collect();
            for (tag, body) in pbe("", sql, &[], &params) {
                write_frontend_frame(client, tag, body).await;
            }
            write_frontend_frame(client, b'S', Vec::new()).await;
        } else {
            write_frontend_frame(client, b'Q', cstring_body(sql)).await;
        }
        let frames = read_until_ready(client).await;
        if has_tag(&frames, b'E') {
            return None;
        }
        let cells: Vec<_> = frames
            .iter()
            .filter(|(t, _)| *t == b'D')
            .flat_map(|(_, b)| decode_data_row(b))
            .flatten()
            .map(|c| String::from_utf8_lossy(&c).into_owned())
            .collect();
        Some(cells.join(" "))
    }
    #[tokio::test]
    async fn buffered_stream_flushes_replies_before_waiting_for_input() {
        let runtime = Arc::new(RedDBRuntime::mem());
        let (io, mut client) = tokio::io::duplex(8192);
        let server = tokio::spawn(handle_connection(
            tokio::io::BufStream::new(io),
            runtime,
            Default::default(),
            None,
            Default::default(),
        ));
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            write_startup(&mut client).await;
            read_until_ready(&mut client).await;
            write_frontend_frame(&mut client, b'P', parse_body("n", "SELECT 42", &[])).await;
            write_frontend_frame(&mut client, b'H', vec![]).await;
            assert_eq!(read_backend_frame(&mut client).await, (b'1', vec![]));
            write_frontend_frame(&mut client, b'S', vec![]).await;
            assert_eq!(read_backend_frame(&mut client).await, (b'Z', b"I".to_vec()));
            write_frontend_frame(&mut client, b'X', vec![]).await;
        })
        .await
        .unwrap();
        server.await.unwrap().unwrap();
    }
    #[tokio::test]
    async fn extended_query_errors_discard_the_batch_until_sync() {
        let rt = Arc::new(RedDBRuntime::mem());
        let mut pg = PgClient::connect(&rt).await;
        let (_, f) = pg
            .ex(vec![pf("p", "SELECT $1::int", &[0]), df(b'S', "p")])
            .await;
        assert_eq!(f[1], (b't', vec![0, 1, 0, 0, 0, 23]));
        for (frame, sqlstate) in [
            (bf("", "p", &[]), "08P01"),
            (df(b'P', "missing"), "34000"),
            (ef("missing", 0), "34000"),
        ] {
            pg.ex_err(vec![frame, pf("ignored", "", &[])], "EZ", sqlstate)
                .await;
        }
        assert_eq!(tags_of(&pg.q("SELECT 1").await), "TDCZ");
        pg.close().await;
    }
    #[tokio::test]
    async fn empty_query_cycles_keep_the_session_usable() {
        let rt = Arc::new(RedDBRuntime::mem());
        let mut pg = PgClient::connect(&rt).await;
        for sql in ["-- ping", " ; /* a /* nested */ b */ ; -- tail\r\n"] {
            assert_eq!(pg.q(sql).await, [(b'I', vec![]), (b'Z', vec![b'I'])]);
        }
        let f = pg
            .ex_tags(
                vec![
                    pf("probe", "/* valid */", &[]),
                    df(b'S', "probe"),
                    bf("p", "probe", &[]),
                    df(b'P', "p"),
                    ef("p", 0),
                ],
                "1tn2nIZ",
            )
            .await;
        assert_eq!(f[1].1, [0, 0]);
        pg.err_q("/* unfinished", "42601").await;
        assert_eq!(tags_of(&pg.q("-- health\rSELECT 1").await), "TDCZ");
        pg.close().await;
    }
    #[tokio::test]
    async fn extended_names_follow_postgres_lifetimes() {
        let rt = Arc::new(RedDBRuntime::mem());
        let mut pg = PgClient::connect(&rt).await;
        let orig = pf("known", "SELECT $1", &[23]);
        let repl = pf("known", "SELECT $1 AS replacement", &[23]);
        pg.ex_err(vec![orig, repl.clone()], "1EZ", "42P05").await;
        let (_, f) = pg.ex(vec![df(b'S', "known")]).await;
        assert_eq!(
            decode_row_description(&f[1].1),
            vec![("?column?".into(), 23)]
        );
        let bind = bf("p", "known", &[Some(b"42")]);
        pg.ex_err(vec![bind.clone(), bind, ef("p", 0)], "2EZ", "42P03")
            .await;
        let f = pg
            .ex_tags(
                vec![
                    (b'C', describe_body(b'S', "known")),
                    repl,
                    bf("", "known", &[Some(b"7")]),
                    df(b'P', ""),
                    ef("", 0),
                ],
                "312TDCZ",
            )
            .await;
        assert_eq!(
            decode_row_description(&f[3].1),
            vec![("replacement".into(), 23)]
        );
        assert_eq!(decode_data_row(&f[4].1), vec![Some(b"7".to_vec())]);
        for reset in [b'P', b'Q'] {
            pg.send(b'P', parse_body("", "SELECT $1", &[23])).await;
            if reset == b'P' {
                let (_, f) = pg.ex(vec![pf("", "SELECT 1; SELECT 2", &[])]).await;
                assert_eq!(err_code(&f), Some("42601"));
                assert_eq!(
                    err_field(&f, b'M'),
                    Some("cannot insert multiple commands into a prepared statement")
                );
            } else {
                pg.q("SELECT 1").await;
            }
            let (_, f) = pg.ex(vec![bf("", "", &[Some(b"7")])]).await;
            assert_eq!(err_code(&f), Some("26000"));
        }
        pg.close().await;
    }
    #[tokio::test]
    async fn extended_portal_resumes_at_exact_limit_without_replaying_rows() {
        let rt = Arc::new(RedDBRuntime::mem());
        let mut pg = PgClient::connect(&rt).await;
        for explicit in [false, true] {
            if explicit {
                assert_eq!(
                    pg.q("BEGIN").await.last().map(|f| f.1.as_slice()),
                    Some(b"T".as_slice())
                );
            }
            for (t, b) in [
                pf("", "SELECT $1", &[23]),
                bf("", "", &[Some(b"42")]),
                ef("", 1),
            ] {
                pg.send(t, b).await;
            }
            assert_eq!(pg.frame().await, (b'1', vec![]));
            assert_eq!(pg.frame().await, (b'2', vec![]));
            let (tag, body) = pg.frame().await;
            assert_eq!(tag, b'D');
            assert_eq!(decode_data_row(&body), vec![Some(b"42".to_vec())]);
            assert_eq!(pg.frame().await, (b's', vec![]));
            if explicit {
                pg.send(b'S', vec![]).await;
                assert_eq!(pg.frame().await, (b'Z', b"T".to_vec()));
            }
            for _ in 0..2 {
                pg.send(b'E', execute_body("", 1)).await;
                assert_eq!(pg.frame().await, (b'C', b"SELECT 0\0".to_vec()));
            }
            if explicit {
                pg.q("ROLLBACK").await;
            }
            pg.send(b'S', vec![]).await;
            assert_eq!(pg.frame().await, (b'Z', b"I".to_vec()));
            pg.ex_err(vec![ef("", 1)], "EZ", "34000").await;
        }
        pg.close().await;
    }
    #[tokio::test]
    async fn extended_parameter_projection_describes_only_on_request() {
        let rt = Arc::new(RedDBRuntime::mem());
        let mut pg = PgClient::connect(&rt).await;
        let f = pg
            .ex_tags(pbe("", "SELECT $1", &[23], &[Some(b"42")]), "12DCZ")
            .await;
        assert_eq!(decode_data_row(&f[2].1), vec![Some(b"42".to_vec())]);
        assert_eq!(decode_command_complete(&f[3].1), "SELECT 1");
        let f = pg
            .ex_tags(
                vec![
                    df(b'S', ""),
                    (
                        b'B',
                        bind_body("", "", &[1], &[Some(&42i32.to_be_bytes())], &[1]),
                    ),
                    df(b'P', ""),
                    ef("", 0),
                ],
                "tT2TDCZ",
            )
            .await;
        assert_eq!(f[0].1, [0, 1, 0, 0, 0, 23]);
        for (i, fmt) in [(1, [0, 0]), (3, [0, 1])] {
            assert_eq!(
                decode_row_description(&f[i].1),
                vec![("?column?".to_owned(), 23)]
            );
            assert!(f[i].1.ends_with(&fmt));
        }
        assert_eq!(
            decode_data_row(&f[4].1),
            vec![Some(42i32.to_be_bytes().to_vec())]
        );
        pg.close().await;
    }
    #[tokio::test]
    async fn extended_parse_bind_execute_returns_rows() {
        let rt = Arc::new(RedDBRuntime::mem());
        let mut pg = PgClient::connect(&rt).await;
        let f = pg
            .ex_tags(
                vec![
                    pf("", "SELECT 1 ORDER BY 2", &[]),
                    bf("", "", &[]),
                    df(b'P', ""),
                    ef("", 0),
                ],
                "EZ",
            )
            .await;
        assert!(f[0].1.windows(7).any(|field| field == b"C42P10\0"));
        let f = pg
            .ex_tags(
                vec![
                    pf("", "SELECT $1::int", &[PgOid::Int4.as_u32()]),
                    (
                        b'B',
                        bind_body("", "", &[0], &[Some(b"42".as_slice())], &[]),
                    ),
                    df(b'P', ""),
                    ef("", 0),
                ],
                "12TDCZ",
            )
            .await;
        assert_eq!(decode_row_description(&f[2].1).len(), 1);
        assert_eq!(decode_data_row(&f[3].1), vec![Some(b"42".to_vec())]);
        assert_eq!(decode_command_complete(&f[4].1), "SELECT 1");
        pg.close().await;
    }
    #[tokio::test]
    async fn failed_bind_does_not_execute_the_previous_unnamed_portal() {
        let rt = session_runtime(&["CREATE TABLE bind_rows (n INT)"]);
        let mut pg = PgClient::connect(&rt).await;
        let ins = pf(
            "",
            "INSERT INTO bind_rows (n) VALUES ($1)",
            &[PgOid::Int4.as_u32()],
        );
        pg.ex_tags(
            vec![
                ins,
                (b'B', bind_body("", "", &[0], &[Some(b" +17 ")], &[])),
                ef("", 0),
            ],
            "12CZ",
        )
        .await;
        pg.ex_err(
            vec![
                (b'B', bind_body("", "", &[0], &[Some(b"4 2")], &[])),
                ef("", 0),
            ],
            "EZ",
            "22023",
        )
        .await;
        pg.ex_err(vec![ef("", 0)], "EZ", "34000").await;
        let result = rt.exec("SELECT n FROM bind_rows");
        let [row] = result.result.records.as_slice() else {
            panic!()
        };
        assert_eq!(row.get("n"), Some(&Value::Integer(17)));
        pg.close().await;
    }
    async fn exchange(
        client: &mut tokio::io::DuplexStream,
        frames: Vec<PgFrame>,
    ) -> (String, Vec<PgFrame>) {
        for (tag, body) in frames {
            write_frontend_frame(client, tag, body).await;
        }
        write_frontend_frame(client, b'S', Vec::new()).await;
        let answer = read_until_ready(client).await;
        (tags_of(&answer), answer)
    }
    fn run_statement(name: &str, params: &[Option<&[u8]>]) -> Vec<PgFrame> {
        vec![bf("", name, params), ef("", 0)]
    }
    fn session_runtime(statements: &[&str]) -> Arc<RedDBRuntime> {
        let runtime = Arc::new(RedDBRuntime::mem());
        change(&runtime, statements);
        runtime
    }
    fn change(runtime: &RedDBRuntime, statements: &[&str]) {
        for statement in statements {
            runtime.exec(statement);
        }
    }
    #[tokio::test]
    async fn prepared_statements_run_after_other_definitions_change() {
        let rt = session_runtime(&[
            "CREATE TABLE people (id INT, name TEXT)",
            "INSERT INTO people (id, name) VALUES (1, 'ada')",
        ]);
        let mut pg = PgClient::connect(&rt).await;
        pg.ex_tags(
            vec![
                pf("read", "SELECT id, name FROM people WHERE id = $1", &[23]),
                df(b'S', "read"),
                pf(
                    "write",
                    "INSERT INTO people (id, name) VALUES ($1, 'x')",
                    &[23],
                ),
                qf("PREPARE by_sql AS SELECT name FROM people WHERE id = 1"),
            ],
            "1tT1CZ",
        )
        .await;
        pg.ready().await;
        for (round, stmt) in [
            "CREATE TABLE another (id INT)",
            "CREATE INDEX people_id ON people (id) USING HASH",
            "ALTER TABLE people ADD COLUMN age INT",
            "DROP TABLE another",
        ]
        .into_iter()
        .enumerate()
        {
            change(&rt, &[stmt]);
            for _ in 0..2 {
                let ans = pg
                    .ex_tags(run_statement("read", &[Some(b"1")]), "2DCZ")
                    .await;
                assert_eq!(
                    decode_data_row(&ans[1].1),
                    [Some(b"1".to_vec()), Some(b"ada".to_vec())]
                );
            }
            let id = (round + 10).to_string();
            pg.ex_tags(run_statement("write", &[Some(id.as_bytes())]), "2CZ")
                .await;
            assert_eq!(tags_of(&pg.q("EXECUTE by_sql").await), "TDCZ");
        }
        assert_eq!(
            rt.exec("SELECT COUNT(*) AS n FROM people").result.records[0].get("n"),
            Some(&Value::Integer(5))
        );
        pg.close().await;
    }
    #[tokio::test]
    async fn a_prepared_statement_with_other_columns_is_refused_before_it_runs() {
        let rt = session_runtime(&[
            "CREATE TABLE people (id INT, name TEXT)",
            "INSERT INTO people (id, name) VALUES (1, 'ada')",
        ]);
        let mut pg = PgClient::connect(&rt).await;
        pg.ex_tags(
            vec![
                pf(
                    "gone",
                    "DELETE FROM people WHERE id = $1 RETURNING *",
                    &[23],
                ),
                df(b'S', "gone"),
                pf("read", "SELECT name FROM people", &[]),
                df(b'S', "read"),
                pf("untold", "SELECT * FROM people", &[]),
            ],
            "1tT1tT1Z",
        )
        .await;
        change(&rt, &["ALTER TABLE people ADD COLUMN age INT"]);
        let refused = |ans: &[PgFrame]| {
            assert_eq!(
                err_field(ans, b'M'),
                Some("cached plan must not change result type")
            );
        };
        refused(
            &pg.ex_err(run_statement("gone", &[Some(b"1")]), "EZ", "0A000")
                .await,
        );
        let ans = pg.ex_tags(run_statement("untold", &[]), "2TDCZ").await;
        assert_eq!(col_names(&ans[1].1), ["id", "name", "age"]);
        pg.ex_tags(run_statement("read", &[]), "2DCZ").await;
        change(
            &rt,
            &[
                "DROP TABLE people",
                "CREATE TABLE people (id INT, name INT)",
                "INSERT INTO people (id, name) VALUES (1, 7)",
            ],
        );
        refused(&pg.ex_err(run_statement("read", &[]), "EZ", "0A000").await);
        pg.close().await;
    }
    #[tokio::test]
    async fn a_prepared_insert_tells_the_columns_of_returning_star() {
        let rt =
            session_runtime(&["CREATE TABLE people (id INT PRIMARY KEY, name TEXT, note TEXT)"]);
        let mut pg = PgClient::connect(&rt).await;
        for (stmt, runs) in [
            (
                "INSERT INTO people (id, name) VALUES ($1, $2) \
                 ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name RETURNING *",
                &[("1", "ada"), ("1", "eve")][..],
            ),
            (
                "INSERT INTO people (id, name) VALUES ($1, $2) RETURNING *",
                &[("2", "bob")],
            ),
        ] {
            for target in [b'S', b'P'] {
                for (id, name) in runs {
                    let id = if target == b'S' {
                        (*id).to_string()
                    } else {
                        format!("1{id}")
                    };
                    let mut frames =
                        run_statement("", &[Some(id.as_bytes()), Some(name.as_bytes())]);
                    frames.insert(usize::from(target == b'P'), df(target, ""));
                    frames.insert(0, pf("", stmt, &[23, 25]));
                    let ans = pg
                        .ex_tags(frames, if target == b'S' { "1tT2DCZ" } else { "12TDCZ" })
                        .await;
                    assert_eq!(cols_of(&ans), ["id", "name", "note"]);
                    assert_eq!(
                        row_of(&ans),
                        [
                            Some(id.as_bytes().to_vec()),
                            Some(name.as_bytes().to_vec()),
                            None
                        ]
                    );
                }
            }
        }
        pg.close().await;
    }
    #[tokio::test]
    async fn a_prepared_insert_follows_the_order_of_the_new_columns() {
        let rt = session_runtime(&["CREATE TABLE pairs (a TEXT, b TEXT)"]);
        let mut pg = PgClient::connect(&rt).await;
        pg.ex(vec![pf(
            "put",
            "INSERT INTO pairs VALUES ($1, $2)",
            &[25, 25],
        )])
        .await;
        change(
            &rt,
            &["DROP TABLE pairs", "CREATE TABLE pairs (b TEXT, a TEXT)"],
        );
        pg.ex_tags(
            run_statement("put", &[Some(b"first"), Some(b"second")]),
            "2CZ",
        )
        .await;
        let rows = rt.exec("SELECT a, b FROM pairs");
        assert_eq!(rows.result.records[0].get("b"), Some(&Value::text("first")));
        assert_eq!(
            rows.result.records[0].get("a"),
            Some(&Value::text("second"))
        );
        pg.close().await;
    }
    #[tokio::test]
    async fn a_prepared_statement_runs_in_the_tenant_that_it_names() {
        let rt = session_runtime(&[
            "CREATE TABLE ten (id INT, org TEXT, val TEXT)",
            "INSERT INTO ten (id, org, val) VALUES (1, 'acme', 'A'), (2, 'globex', 'G')",
            "ALTER TABLE ten ENABLE TENANCY ON (org)",
        ]);
        let mut pg = PgClient::connect(&rt).await;
        for (tenant, id, val) in [("acme", "1", "A"), ("globex", "2", "G")] {
            let row = [id, tenant, val].map(|v| Some(v.as_bytes().to_vec()));
            let within = |s: &str| format!("WITHIN TENANT '{tenant}' {s}");
            for (stmt, params) in [
                (within("SELECT * FROM ten"), &[][..]),
                (within("SELECT * FROM ten WHERE id IN (1, 2)"), &[]),
                (
                    within("SELECT * FROM ten WHERE id = $1::int"),
                    &[Some(id.as_bytes())],
                ),
            ] {
                let mut frames = vec![pf("", &stmt, &[]), df(b'S', "")];
                frames.extend(run_statement("", params));
                let ans = pg.ex_tags(frames, "1tT2DCZ").await;
                assert_eq!(col_names(&ans[2].1), ["id", "org", "val"]);
                assert_eq!(decode_data_row(&ans[4].1), row);
            }
        }
        pg.close().await;
    }
    #[tokio::test]
    async fn a_portal_keeps_the_rows_it_has_read() {
        let rt = session_runtime(&[
            "CREATE TABLE counted (id INT)",
            "INSERT INTO counted (id) VALUES (1), (2), (3)",
        ]);
        let mut pg = PgClient::connect(&rt).await;
        pg.q("BEGIN").await;
        pg.ex_tags(
            vec![
                pf("all", "SELECT id FROM counted ORDER BY id", &[]),
                bf("cursor", "all", &[]),
                df(b'P', "cursor"),
                ef("cursor", 1),
            ],
            "12TDsZ",
        )
        .await;
        change(&rt, &["CREATE TABLE another (id INT)"]);
        let ans = pg.ex_tags(vec![ef("cursor", 0)], "DDCZ").await;
        assert_eq!(decode_data_row(&ans[1].1), [Some(b"3".to_vec())]);
        pg.close().await;
    }
    #[test]
    fn prepared_pg_utility_statements_preserve_ddl_and_transactions() {
        let runtime = RedDBRuntime::mem();
        let ctx = PgCtx::new(&runtime, None);
        let exec = |sql: &str, params: Vec<ParamValue>| {
            let p = ctx.reg.prepare(&runtime, sql).unwrap();
            ctx.execute_query_result(p.id, sql, &params)
                .unwrap_or_else(|e| panic!("{sql}: {e}"))
        };
        exec("CREATE TABLE pg_utilities (id INT)", vec![]);
        exec("BEGIN", vec![]);
        exec(
            "INSERT INTO pg_utilities (id) VALUES ($1)",
            vec![ParamValue::Int64(1)],
        );
        exec("SAVEPOINT before_second", vec![]);
        exec(
            "INSERT INTO pg_utilities (id) VALUES ($1)",
            vec![ParamValue::Int64(2)],
        );
        exec("ROLLBACK TO SAVEPOINT before_second", vec![]);
        exec("COMMIT", vec![]);
        let res = exec("SELECT id FROM pg_utilities", vec![]);
        assert_eq!(res.result.records.len(), 1);
        assert_eq!(res.result.records[0].get("id"), Some(&Value::Integer(1)));
        exec("DROP TABLE pg_utilities", vec![]);
        assert!(runtime
            .db()
            .store()
            .get_collection("pg_utilities")
            .is_none());
    }
    #[tokio::test]
    async fn extended_table_projection_honors_binary_bind_even_for_empty_results() {
        let rt = session_runtime(&[
            "CREATE TABLE pg_binary (id INTEGER PRIMARY KEY)",
            "INSERT INTO pg_binary (id) VALUES (42)",
        ]);
        let mut pg = PgClient::connect(&rt).await;
        let oid = PgOid::Int4.as_u32();
        pg.send(
            b'P',
            parse_body("s", "SELECT id FROM pg_binary WHERE id = $1", &[oid]),
        )
        .await;
        for id in [b"42", b"43"] {
            let f = pg
                .ex_tags(
                    vec![
                        (b'B', bind_body("", "s", &[], &[Some(id.as_slice())], &[1])),
                        df(b'P', ""),
                        ef("", 0),
                    ],
                    if id == b"42" { "12TDCZ" } else { "2TCZ" },
                )
                .await;
            let desc = if id == b"42" {
                assert_eq!(
                    decode_data_row(&f[3].1),
                    [Some(42i32.to_be_bytes().to_vec())]
                );
                &f[2].1
            } else {
                &f[1].1
            };
            assert_eq!(decode_row_description(desc), [("id".to_owned(), oid)]);
            assert!(desc.ends_with(&1i16.to_be_bytes()));
        }
        pg.close().await;
    }
    #[tokio::test]
    async fn extended_repeated_execute_parses_prepared_shape_once() {
        let rt = session_runtime(&[
            "CREATE TABLE pg_parse_once (id INT)",
            "INSERT INTO pg_parse_once (id) VALUES (42)",
        ]);
        let mut st = PgState::new(&rt, None);
        let (mut server_io, _client_io) = tokio::io::duplex(64 * 1024);
        st.handle_parse(
            &mut server_io,
            ParseMessage {
                statement: "parse_once_stmt".into(),
                query: "SELECT id FROM pg_parse_once WHERE id = $1".into(),
                param_type_oids: vec![PgOid::Int4.as_u32()],
            },
        )
        .await
        .unwrap();
        assert_eq!(st.ctx.reg.parse_count(), 1);
        st.handle_bind(
            &mut server_io,
            BindMessage {
                portal: "parse_once_portal".into(),
                statement: "parse_once_stmt".into(),
                param_format_codes: vec![0],
                params: vec![Some(b"42".to_vec())],
                result_format_codes: vec![],
            },
        )
        .await
        .unwrap();
        let mut server_io = ExecutionResponseWriter::new(server_io, None);
        for _ in 0..2 {
            st.handle_execute(
                &mut server_io,
                ExecuteMessage {
                    portal: "parse_once_portal".into(),
                    max_rows: 0,
                },
            )
            .await
            .unwrap();
        }
        assert_eq!(st.ctx.reg.parse_count(), 1);
    }
    #[tokio::test]
    async fn non_loopback_plaintext_refuses_cleartext_password_without_tls() {
        let runtime = Arc::new(RedDBRuntime::mem());
        runtime.set_auth_store(strict_auth("alice", "secret", Role::Write));
        let cfg = PgWireConfig {
            bind_addr: "0.0.0.0:5432".into(),
            ..Default::default()
        };
        expect_auth_err(runtime, cfg, "alice", None, "28000").await;
    }
    #[test]
    fn scalar_parameter_detection_preserves_case_whitespace_and_utf8() {
        for (sql, index) in [
            ("sElEcT $1", Some(0)),
            (" SELECT   $2 ; ", Some(1)),
            ("SeLeCt CaSt($3 As bigint)", Some(2)),
            ("SELECT $0", None),
            ("SELECT 価格 FROM t WHERE id = $1", None),
            ("SELECT $1 FROM t", None),
            ("SELECT '$1'", None),
            ("SELECT $1 + $2", None),
        ] {
            assert_eq!(pg_scalar_select_param_index(sql), index);
        }
    }
    #[test]
    fn infer_pg_cast_param_type_oids_from_parameter_casts() {
        assert_eq!(
            infer_pg_cast_param_type_oids("INSERT INTO t (id, name) VALUES ($1::int, $2::text)"),
            vec![(0, PgOid::Int4.as_u32()), (1, PgOid::Text.as_u32())]
        );
        assert_eq!(
            infer_pg_cast_param_type_oids("SEARCH SIMILAR [1.0] COLLECTION v LIMIT $1::int8"),
            vec![(0, PgOid::Int8.as_u32())]
        );
    }
    #[test]
    fn pg_session_compat_accepts_driver_setup_set_commands() {
        assert_eq!(
            pg_session_compat_command_tag("SET extra_float_digits = 3"),
            Some("SET")
        );
        assert_eq!(
            pg_session_compat_command_tag("SET application_name = 'pgjdbc'"),
            Some("SET")
        );
        assert_eq!(pg_session_compat_command_tag("SELECT 1"), None);
    }
    #[tokio::test]
    async fn set_config_changes_the_setting() {
        let rt = Arc::new(RedDBRuntime::mem());
        let mut pg = PgClient::connect(&rt).await;
        for (n, set) in ["SET", "set", "SET /* a comment */"]
            .into_iter()
            .enumerate()
        {
            let f = pg
                .q(&format!("{set} CONFIG probe.key{n} = 'value{n}'"))
                .await;
            assert_eq!(f[0], (b'C', b"SET\0".to_vec()));
            assert!(format!("{:?}", rt.exec("SHOW CONFIG probe").result.records)
                .contains(&format!("value{n}")));
        }
        for sql in [
            "SET CONFIG probe.key",
            "SET SECRET probe.key",
            "SET /* a comment */ LOCAL TENANT 'acme'",
        ] {
            assert_eq!(pg.q(sql).await[0].0, b'E');
        }
        pg.close().await;
    }
    #[tokio::test]
    async fn local_tenant_lasts_until_the_transaction_ends() {
        let rt = Arc::new(RedDBRuntime::mem());
        let mut pg = PgClient::connect(&rt).await;
        for prepared in [false, true] {
            for (sql, expected) in [
                ("SET LOCAL TENANT 'acme'", "error"),
                ("BEGIN", "BEGIN"),
                ("SET LOCAL TENANT 'acme'", "SET"),
                ("SELECT CURRENT_TENANT() AS tenant", "acme"),
                ("SET LOCAL TENANT = 'globex'", "SET"),
                ("SELECT CURRENT_TENANT() AS tenant", "globex"),
                ("COMMIT", "COMMIT"),
                ("SELECT CURRENT_TENANT() AS tenant", ""),
                ("BEGIN", "BEGIN"),
                ("SET LOCAL TENANT 'acme'", "SET"),
                ("ROLLBACK", "ROLLBACK"),
                ("SELECT CURRENT_TENANT() AS tenant", ""),
                ("BEGIN", "BEGIN"),
                ("SET LOCAL TENANT 'acme'", "SET"),
                ("SET LOCAL TENANT acme", "error"),
                ("SELECT CURRENT_TENANT() AS tenant", "error"),
                ("COMMIT", "ROLLBACK"),
                ("SELECT CURRENT_TENANT() AS tenant", ""),
            ] {
                let frames = if prepared {
                    pg.ex(vec![
                        pf("", sql, &[]),
                        bf("", "", &[]),
                        df(b'P', ""),
                        ef("", 0),
                    ])
                    .await
                    .1
                } else {
                    pg.q(sql).await
                };
                let answer = frames
                    .iter()
                    .find_map(|(tag, body)| match tag {
                        b'E' => Some("error".to_owned()),
                        b'D' => Some(
                            decode_data_row(body)
                                .swap_remove(0)
                                .map(|v| String::from_utf8(v).unwrap())
                                .unwrap_or_default(),
                        ),
                        b'C' => Some(String::from_utf8_lossy(&body[..body.len() - 1]).into_owned()),
                        _ => None,
                    })
                    .unwrap_or_default();
                assert_eq!(answer, expected);
            }
        }
        pg.close().await;
    }
    #[tokio::test]
    async fn nullable_timestamp_row_description_preserves_type_in_both_row_orders() {
        let runtime = RedDBRuntime::mem();
        let timestamp = Value::TimestampMs(1_796_650_225_123);
        for (cells, null_index) in [
            ([Value::Null, timestamp.clone()], 1),
            ([timestamp, Value::Null], 2),
        ] {
            let mut result = UnifiedResult::with_columns(vec!["last_login".into()]);
            for cell in cells {
                let mut record = UnifiedRecord::new();
                record.set("last_login", cell);
                result.push(record);
            }
            let qr = RuntimeQueryResult::select(
                "SELECT last_login FROM logins".into(),
                QueryMode::Sql,
                "select",
                "runtime",
                result,
            );
            let mut out = Vec::new();
            emit_success_result(&mut out, (&runtime, None), &qr)
                .await
                .unwrap();
            let frames = decode_frames(&out);
            assert_eq!(frames.iter().map(|(t, _)| *t).collect::<Vec<_>>(), b"TDDC");
            let columns = decode_row_description(frames[0].1);
            let idx = columns.iter().position(|(n, _)| n == "last_login").unwrap();
            assert_eq!(columns[idx].1, PgOid::TimestampTz.as_u32());
            assert_eq!(decode_data_row(frames[null_index].1)[idx], None);
            assert!(decode_data_row(frames[3 - null_index].1)[idx].is_some());
        }
    }
    #[tokio::test]
    async fn ask_success_result_uses_canonical_pg_wire_row_shape() {
        let cols = [
            "answer",
            "provider",
            "model",
            "prompt_tokens",
            "completion_tokens",
            "sources_count",
            "sources_flat",
            "citations",
            "validation",
        ];
        let mut result =
            UnifiedResult::with_columns(cols.into_iter().map(str::to_string).collect());
        let mut record = UnifiedRecord::new();
        for (k, v) in [
            ("answer", Value::text("Deploy failed [^1].")),
            ("provider", Value::text("openai")),
            ("model", Value::text("gpt-4o-mini")),
            ("prompt_tokens", Value::Integer(11)),
            ("completion_tokens", Value::Integer(7)),
            ("sources_flat", Value::Json(br#"[{"urn":"urn:reddb:row:deployments:1","kind":"row","collection":"deployments","id":"1"}]"#.to_vec())),
            ("citations", Value::Json(br#"[{"marker":1,"urn":"urn:reddb:row:deployments:1"}]"#.to_vec())),
            ("validation", Value::Json(br#"{"ok":true,"warnings":[],"errors":[]}"#.to_vec())),
        ] {
            record.set(k, v);
        }
        result.push(record);
        let qr = RuntimeQueryResult::select(
            "ASK 'why did deploy fail?'".into(),
            QueryMode::Sql,
            "ask",
            "runtime-ai",
            result,
        );
        let mut out = Vec::new();
        let rt = RedDBRuntime::mem();
        emit_success_result(&mut out, (&rt, None), &qr)
            .await
            .unwrap();
        let frames = decode_frames(&out);
        assert_eq!(frames.iter().map(|(t, _)| *t).collect::<Vec<_>>(), b"TDC");
        let expected_cols: Vec<_> = [
            ("answer", PgOid::Text),
            ("cache_hit", PgOid::Bool),
            ("citations", PgOid::Jsonb),
            ("completion_tokens", PgOid::Int8),
            ("cost_usd", PgOid::Numeric),
            ("mode", PgOid::Text),
            ("model", PgOid::Text),
            ("prompt_tokens", PgOid::Int8),
            ("provider", PgOid::Text),
            ("retry_count", PgOid::Int8),
            ("sources_flat", PgOid::Jsonb),
            ("validation", PgOid::Jsonb),
        ]
        .into_iter()
        .map(|(n, o)| (n.to_string(), o.as_u32()))
        .collect();
        assert_eq!(decode_row_description(frames[0].1), expected_cols);
        let cells = decode_data_row(frames[1].1);
        assert_eq!(cells.len(), 12);
        for (i, want) in [
            (0, b"Deploy failed [^1].".as_slice()),
            (1, b"f"),
            (4, b"0"),
            (5, b"strict"),
            (9, b"0"),
        ] {
            assert_eq!(cells[i].as_deref(), Some(want));
        }
        assert!(std::str::from_utf8(cells[10].as_deref().unwrap())
            .unwrap()
            .contains(r#""payload""#));
        assert_eq!(decode_command_complete(frames[2].1), "SELECT 1");
    }
    fn decode_frames(bytes: &[u8]) -> Vec<(u8, &[u8])> {
        let mut pos = 0;
        let mut frames = Vec::new();
        while pos < bytes.len() {
            let tag = bytes[pos];
            let len = u32::from_be_bytes(bytes[pos + 1..pos + 5].try_into().unwrap()) as usize;
            let body_end = pos + 1 + len;
            frames.push((tag, &bytes[pos + 5..body_end]));
            pos = body_end;
        }
        frames
    }
    fn decode_row_description(body: &[u8]) -> Vec<(String, u32)> {
        let count = i16::from_be_bytes([body[0], body[1]]) as usize;
        let mut pos = 2;
        let mut columns = Vec::with_capacity(count);
        for _ in 0..count {
            let end = body[pos..].iter().position(|&b| b == 0).unwrap() + pos;
            let name = std::str::from_utf8(&body[pos..end]).unwrap().to_string();
            pos = end + 7;
            let oid = u32::from_be_bytes(body[pos..pos + 4].try_into().unwrap());
            pos += 12;
            columns.push((name, oid));
        }
        columns
    }
    fn decode_data_row(body: &[u8]) -> Vec<Option<Vec<u8>>> {
        let count = i16::from_be_bytes([body[0], body[1]]) as usize;
        let mut pos = 2;
        let mut cells = Vec::with_capacity(count);
        for _ in 0..count {
            let len = i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap());
            pos += 4;
            if len < 0 {
                cells.push(None);
            } else {
                let len = len as usize;
                cells.push(Some(body[pos..pos + len].to_vec()));
                pos += len;
            }
        }
        cells
    }
    fn decode_command_complete(body: &[u8]) -> &str {
        let nul = body.iter().position(|&b| b == 0).unwrap_or(body.len());
        std::str::from_utf8(&body[..nul]).unwrap()
    }
    async fn write_startup<W: AsyncWrite + Unpin>(stream: &mut W) {
        write_startup_params(stream, &[("user", "reddb")]).await;
    }
    async fn write_startup_params<W: AsyncWrite + Unpin>(stream: &mut W, params: &[(&str, &str)]) {
        write_startup_version(stream, super::super::protocol::PG_PROTOCOL_V3, params).await;
    }
    async fn write_startup_version<W: AsyncWrite + Unpin>(
        stream: &mut W,
        version: u32,
        params: &[(&str, &str)],
    ) {
        let mut payload = version.to_be_bytes().to_vec();
        for (name, value) in params {
            push_pg_cstring(&mut payload, name);
            push_pg_cstring(&mut payload, value);
        }
        payload.push(0);
        stream
            .write_all(&((payload.len() + 4) as u32).to_be_bytes())
            .await
            .unwrap();
        stream.write_all(&payload).await.unwrap();
    }
    fn cstring_body(value: &str) -> Vec<u8> {
        let mut out = Vec::new();
        push_pg_cstring(&mut out, value);
        out
    }
    fn error_response_field(body: &[u8], field_tag: u8) -> Option<&str> {
        let mut pos = 0;
        while pos < body.len() && body[pos] != 0 {
            let tag = body[pos];
            pos += 1;
            let end = body[pos..].iter().position(|&b| b == 0)? + pos;
            if tag == field_tag {
                return std::str::from_utf8(&body[pos..end]).ok();
            }
            pos = end + 1;
        }
        None
    }
    async fn write_frontend_frame<W: AsyncWrite + Unpin>(
        stream: &mut W,
        tag: u8,
        payload: Vec<u8>,
    ) {
        stream.write_all(&[tag]).await.unwrap();
        stream
            .write_all(&((payload.len() + 4) as u32).to_be_bytes())
            .await
            .unwrap();
        stream.write_all(&payload).await.unwrap();
    }
    async fn read_backend_frame<R: AsyncRead + Unpin>(stream: &mut R) -> PgFrame {
        let mut hdr = [0u8; 5];
        stream.read_exact(&mut hdr).await.unwrap();
        let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        let mut body = vec![0u8; len - 4];
        stream.read_exact(&mut body).await.unwrap();
        (hdr[0], body)
    }
    async fn read_until_ready<R: AsyncRead + Unpin>(stream: &mut R) -> Vec<PgFrame> {
        let mut frames = Vec::new();
        loop {
            let frame = read_backend_frame(stream).await;
            let done = frame.0 == b'Z';
            frames.push(frame);
            if done {
                return frames;
            }
        }
    }
    fn parse_body(statement: &str, query: &str, oids: &[u32]) -> Vec<u8> {
        let mut out = Vec::new();
        push_pg_cstring(&mut out, statement);
        push_pg_cstring(&mut out, query);
        out.extend_from_slice(&(oids.len() as i16).to_be_bytes());
        for oid in oids {
            out.extend_from_slice(&oid.to_be_bytes());
        }
        out
    }
    fn bind_body(
        portal: &str,
        statement: &str,
        formats: &[i16],
        params: &[Option<&[u8]>],
        result_formats: &[i16],
    ) -> Vec<u8> {
        let mut out = Vec::new();
        let push_i16s = |out: &mut Vec<u8>, s: &[i16]| {
            out.extend_from_slice(&(s.len() as i16).to_be_bytes());
            for v in s {
                out.extend_from_slice(&v.to_be_bytes());
            }
        };
        push_pg_cstring(&mut out, portal);
        push_pg_cstring(&mut out, statement);
        push_i16s(&mut out, formats);
        out.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for p in params {
            match p {
                Some(bytes) => {
                    out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    out.extend_from_slice(bytes);
                }
                None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            }
        }
        push_i16s(&mut out, result_formats);
        out
    }
    fn describe_body(target: u8, name: &str) -> Vec<u8> {
        let mut out = vec![target];
        push_pg_cstring(&mut out, name);
        out
    }
    fn execute_body(portal: &str, max_rows: u32) -> Vec<u8> {
        let mut out = Vec::new();
        push_pg_cstring(&mut out, portal);
        out.extend_from_slice(&max_rows.to_be_bytes());
        out
    }
    fn push_pg_cstring(out: &mut Vec<u8>, value: &str) {
        out.extend_from_slice(value.as_bytes());
        out.push(0);
    }
    #[tokio::test]
    async fn buffered_pgwire_emits_500_rows_intact() {
        let rt = session_runtime(&["CREATE TABLE pg_buf_rows (id BIGINT PRIMARY KEY, v INTEGER)"]);
        let vals = (1..=500)
            .map(|i| format!("({i}, {})", i * 10))
            .collect::<Vec<_>>()
            .join(", ");
        rt.exec(&format!("INSERT INTO pg_buf_rows (id, v) VALUES {vals}"));
        let (mut pg, _) = PgClient::connect_with(
            &rt,
            &[("user", "reddb")],
            Default::default(),
            Default::default(),
            256 * 1024,
        )
        .await;
        let frames = pg.q("SELECT id, v FROM pg_buf_rows ORDER BY id").await;
        assert_eq!(frames.iter().filter(|(t, _)| *t == b'D').count(), 500);
        assert!(frames
            .iter()
            .any(|(t, b)| *t == b'C' && b == b"SELECT 500\0"));
        pg.close().await;
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pgwire_wires_pre_auth_and_transaction_admission_gate_without_deadlock_or_idle_hold() {
        let rt = Arc::new(RedDBRuntime::mem());
        rt.set_execution_admission_gate_disabled(false);
        rt.configure_transaction_admission(1, 0, 2);
        let mut pg = PgClient::connect(&rt).await;
        let adm = rt.execution_admission();
        let pre = adm.pre_auth().snapshot();
        assert_eq!((pre.admitted_total, pre.active), (1, 0));
        assert!(has_tag(&pg.q("SELECT 1").await, b'D'));
        let txn = adm.transaction_gate().snapshot();
        assert_eq!((txn.admitted_total, txn.active), (1, 0));
        pg.q("BEGIN").await;
        assert_eq!(adm.transaction_gate().snapshot().active, 1);
        assert!(has_tag(&pg.q("SELECT 2").await, b'D'));
        pg.q("COMMIT").await;
        let txn = adm.transaction_gate().snapshot();
        assert_eq!((txn.active, txn.admitted_total), (0, 2));
        let held = adm.transaction_gate().acquire().await.unwrap();
        let sat = pg.err_q("SELECT 3", "53000").await;
        assert!(err_field(&sat, b'M')
            .unwrap()
            .contains("transaction_queue_full"));
        assert_eq!(adm.transaction_gate().snapshot().rejected_total, 1);
        rt.set_execution_admission_gate_disabled(true);
        assert!(has_tag(&pg.q("SELECT 4").await, b'D'));
        drop(held);
        pg.close().await;
    }
    #[tokio::test]
    async fn b118a_pgwire_default_transaction_read_only_enforces_25006_and_isolates_rw_sibling() {
        const RO_ON: &[u8] = b"default_transaction_read_only\0on\0";
        const RO_OFF: &[u8] = b"default_transaction_read_only\0off\0";
        let rt = session_runtime(&[
            "CREATE TABLE pg_b118a (id INTEGER PRIMARY KEY, name TEXT)",
            "INSERT INTO pg_b118a (id, name) VALUES (1, 'seed')",
        ]);
        let (mut ro, startup) = PgClient::connect_params(
            &rt,
            &[("user", "reddb"), ("default_transaction_read_only", "on")],
        )
        .await;
        assert!(has_param(&startup, RO_ON));
        for sql in [
            "SHOW default_transaction_read_only",
            "SHOW transaction_read_only",
        ] {
            assert_eq!(row_of(&ro.q(sql).await), vec![Some(b"on".to_vec())]);
        }
        for sql in [
            "SELECT id, name FROM pg_b118a WHERE id = 1",
            "BEGIN READ ONLY",
            "SELECT COUNT(*) FROM pg_b118a",
            "COMMIT",
        ] {
            ro.ok_q(sql).await;
        }
        let (_, ext_sel) = ro
            .ex(pbe(
                "ro_sel",
                "SELECT name FROM pg_b118a WHERE id = $1",
                &[23],
                &[Some(b"1")],
            ))
            .await;
        assert!(has_tag(&ext_sel, b'D') && !has_tag(&ext_sel, b'E'));
        for sql in [
            "INSERT INTO pg_b118a (id, name) VALUES (2, 'blocked')",
            "UPDATE pg_b118a SET name = 'mut' WHERE id = 1",
            "DELETE FROM pg_b118a WHERE id = 1",
            "CREATE TABLE pg_b118a_blocked (id INTEGER PRIMARY KEY)",
            "BEGIN READ WRITE",
            "START TRANSACTION READ WRITE",
            "SET TRANSACTION READ WRITE",
            "SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE",
            "SET default_transaction_read_only = off",
            "COPY pg_b118a FROM STDIN",
            "SELECT * FROM pg_b118a WHERE id = 1 FOR UPDATE",
        ] {
            ro.err_q(sql, "25006").await;
        }
        assert!(has_param(
            &ro.q("RESET default_transaction_read_only").await,
            RO_ON
        ));
        ro.err_q(
            "INSERT INTO pg_b118a (id, name) VALUES (98, 'still-blocked')",
            "25006",
        )
        .await;
        let (_, ext_ins) = ro
            .ex(pbe(
                "ro_ins",
                "INSERT INTO pg_b118a (id, name) VALUES ($1, $2)",
                &[23, 25],
                &[Some(b"99"), Some(b"nope")],
            ))
            .await;
        assert_eq!(err_code(&ext_ins), Some("25006"));
        let (mut rw, rw_startup) = PgClient::connect_params(&rt, &[("user", "reddb")]).await;
        assert!(has_param(&rw_startup, RO_OFF));
        rw.ok_q("INSERT INTO pg_b118a (id, name) VALUES (2, 'rw-ok')")
            .await;
        assert!(has_param(
            &rw.q("SET default_transaction_read_only = on").await,
            RO_ON
        ));
        rw.err_q(
            "INSERT INTO pg_b118a (id, name) VALUES (3, 'temp-blocked')",
            "25006",
        )
        .await;
        assert!(has_param(
            &rw.q("SET default_transaction_read_only = off").await,
            RO_OFF
        ));
        rw.ok_q("INSERT INTO pg_b118a (id, name) VALUES (3, 'rw-restored')")
            .await;
        assert_eq!(
            rt.exec("SELECT COUNT(*) AS n FROM pg_b118a").result.records[0].get("n"),
            Some(&Value::Integer(3))
        );
        ro.close().await;
        rw.close().await;
    }
    #[tokio::test]
    async fn b126_pgwire_read_only_replication_slots_reject_create_and_drop() {
        let dir = tempfile::tempdir().unwrap();
        let rt = Arc::new(
            RedDBRuntime::with_options(
                RedDBOptions::persistent(dir.path().join("primary.rdb"))
                    .with_replication(crate::replication::ReplicationConfig::primary()),
            )
            .unwrap(),
        );
        let auth = strict_auth("slot_admin", "secret", Role::Admin);
        attach_policy(
            &auth,
            "slot_admin",
            "b126_replication",
            r#"{"id":"b126_replication","version":1,"statements":[{"effect":"allow","actions":["cluster:replication:stream"],"resources":["cluster:replication"]}]}"#,
        );
        rt.set_auth_store(auth);
        let connect = |read_only: bool| {
            let rt = Arc::clone(&rt);
            async move {
                let mut params = vec![("user", "slot_admin"), ("replication", "database")];
                if read_only {
                    params.push(("default_transaction_read_only", "on"));
                }
                let (pg, startup) = PgClient::connect_auth(&rt, &params, "secret", None).await;
                assert!(!has_tag(&startup, b'E'));
                if read_only {
                    assert!(has_param(&startup, b"default_transaction_read_only\0on\0"));
                }
                pg
            }
        };
        let create_slot = |slot: &str| {
            format!("CREATE_REPLICATION_SLOT {slot} LOGICAL pgoutput NOEXPORT_SNAPSHOT")
        };
        let mut rw = connect(false).await;
        assert!(has_tag(&rw.q(&create_slot("b126_existing")).await, b'C'));
        let mut ro = connect(true).await;
        assert!(has_tag(&ro.q("IDENTIFY_SYSTEM").await, b'D'));
        ro.err_q(&create_slot("b126_new"), "25006").await;
        ro.err_q("DROP_REPLICATION_SLOT b126_existing", "25006")
            .await;
        assert!(has_tag(&rw.q(&create_slot("b126_new")).await, b'C'));
        assert!(has_tag(
            &rw.q("DROP_REPLICATION_SLOT b126_existing").await,
            b'C'
        ));
        for (slot, begin_sql) in [
            (
                "b126_txn",
                "BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ",
            ),
            ("b126_regular", "BEGIN READ ONLY"),
        ] {
            assert!(has_tag(&rw.q(&create_slot(slot)).await, b'C'));
            assert!(has_tag(&rw.q(begin_sql).await, b'C'));
            rw.err_q(&format!("DROP_REPLICATION_SLOT {slot}"), "25006")
                .await;
            assert!(has_tag(&rw.q("ROLLBACK").await, b'C'));
            assert!(has_tag(
                &rw.q(&format!("DROP_REPLICATION_SLOT {slot}")).await,
                b'C'
            ));
        }
        ro.close().await;
        rw.close().await;
    }

    #[tokio::test]
    async fn pgwire_zero_copy_framing_bulk_pipelined_and_copy_parity() {
        let rt = Arc::new(RedDBRuntime::mem());
        let mut pg = PgClient::connect(&rt).await;
        assert!(has_tag(
            &pg.q("CREATE TABLE orders (id BIGINT PRIMARY KEY, amount BIGINT, note TEXT)")
                .await,
            b'C'
        ));

        // 1. >4 KiB bulk INSERT exceeding old 512B stack buffer.
        let mut bulk = String::from("INSERT INTO orders (id, amount, note) VALUES ");
        let mut expected_sum = 0i64;
        for i in 1..=100i64 {
            if i > 1 {
                bulk.push(',');
            }
            let amount = i * 10;
            expected_sum += amount;
            bulk.push_str(&format!(
                "({i}, {amount}, 'note-payload-padding-for-large-frame-{i:04}')"
            ));
        }
        assert!(bulk.len() > 4096);
        let bulk_frames = pg.q(&bulk).await;
        assert!(bulk_frames
            .iter()
            .any(|(t, p)| *t == b'C' && p == b"INSERT 0 100\0"));

        // 2. SELECT COUNT(*), SUM(amount) (skips wildcard tokenizer + metadata parser).
        let agg = pg.q("SELECT COUNT(*), SUM(amount) FROM orders").await;
        let row = row_of(&agg);
        assert_eq!(row[0].as_deref(), Some(b"100".as_slice()));
        assert_eq!(row[1].as_deref(), Some(expected_sum.to_string().as_bytes()));

        // 3. Pipelined Parse + Bind + Describe + Execute + Sync in a single burst.
        let (tags, piped) = pg
            .ex(vec![
                pf("s1", "SELECT id, amount FROM orders WHERE id = $1", &[]),
                bf("p1", "s1", &[Some(b"42")]),
                df(b'P', "p1"),
                ef("p1", 0),
            ])
            .await;
        assert_eq!(tags, "12TDCZ");
        let piped_row = row_of(&piped);
        assert_eq!(piped_row[0].as_deref(), Some(b"42".as_slice()));
        assert_eq!(piped_row[1].as_deref(), Some(b"420".as_slice()));

        // 4. UPDATE, DELETE, and 0-row SELECT declared OIDs.
        let upd = pg.q("UPDATE orders SET amount = 999 WHERE id = 1").await;
        assert!(upd.iter().any(|(t, p)| *t == b'C' && p == b"UPDATE 1\0"));
        let del = pg.q("DELETE FROM orders WHERE id = 2").await;
        assert!(del.iter().any(|(t, p)| *t == b'C' && p == b"DELETE 1\0"));
        let empty = pg
            .q("SELECT id, amount, note FROM orders WHERE id = -999")
            .await;
        assert!(has_tag(&empty, b'T'));
        assert!(!has_tag(&empty, b'D'));
        assert!(empty.iter().any(|(t, p)| *t == b'C' && p == b"SELECT 0\0"));

        // 5. COPY FROM STDIN followed immediately by SELECT (drains PgRx buffer cleanly).
        pg.send(
            b'Q',
            cstring_body("COPY orders (id, amount, note) FROM STDIN WITH (FORMAT csv)"),
        )
        .await;
        let copy_in = pg.frame().await;
        assert_eq!(copy_in.0, b'G');
        pg.send(b'd', b"1001,777,from-copy\n".to_vec()).await;
        pg.send(b'c', Vec::new()).await;
        let copy_done = pg.ready().await;
        assert!(copy_done
            .iter()
            .any(|(t, p)| *t == b'C' && p == b"COPY 1\0"));
        let after_copy = pg.q("SELECT note FROM orders WHERE id = 1001").await;
        let after_row = row_of(&after_copy);
        assert_eq!(after_row[0].as_deref(), Some(b"from-copy".as_slice()));

        // 6. Metadata query fast guard still serves CURRENT_DATABASE() and WITH pg_catalog CTE.
        let db_frames = pg.q("SELECT CURRENT_DATABASE()").await;
        assert!(has_tag(&db_frames, b'D'));
        let cte_catalog = pg
            .q("WITH rels AS (SELECT relname FROM pg_catalog.pg_class LIMIT 1) SELECT relname FROM rels")
            .await;
        assert!(
            !has_tag(&cte_catalog, b'E'),
            "WITH pg_catalog CTE must hit catalog translation: {cte_catalog:?}"
        );
        assert!(has_tag(&cte_catalog, b'D'));

        // 7. Inline comments directly adjacent to keywords must still classify & dispatch cleanly.
        let commented = pg
            .q("BEGIN/*c*/; INSERT INTO orders (id, amount, note) VALUES (2001, 5, 'ok'); COMMIT--done")
            .await;
        assert!(
            !has_tag(&commented, b'E'),
            "inline comments on txn control must succeed: {commented:?}"
        );
        let temp_comment = pg
            .q("CREATE/*c*/TEMP TABLE t_inline_comment (id INT)")
            .await;
        assert!(
            !has_tag(&temp_comment, b'E'),
            "CREATE/*c*/TEMP TABLE must route to temporary tables: {temp_comment:?}"
        );
        pg.close().await;
    }

    #[tokio::test]
    async fn logical_replication_snapshot_read_only_rejects_dml_and_copy() {
        let dir = tempfile::tempdir().unwrap();
        let rt = Arc::new(
            RedDBRuntime::with_options(
                RedDBOptions::persistent(dir.path().join("primary.rdb"))
                    .with_replication(crate::replication::ReplicationConfig::primary()),
            )
            .unwrap(),
        );
        let auth = strict_auth("repl_ro_guard", "secret", Role::Admin);
        attach_policy(
            &auth,
            "repl_ro_guard",
            "repl_ro_guard_policy",
            r#"{"id":"repl_ro_guard_policy","version":1,"statements":[{"effect":"allow","actions":["cluster:replication:stream","*"],"resources":["*"]}]}"#,
        );
        rt.set_auth_store(auth);

        let (mut admin, startup) =
            PgClient::connect_auth(&rt, &[("user", "repl_ro_guard")], "secret", None).await;
        assert!(!has_tag(&startup, b'E'));
        assert!(has_tag(
            &admin
                .q("CREATE TABLE repl_guard_t (id INT PRIMARY KEY)")
                .await,
            b'C'
        ));
        admin.close().await;

        let (mut repl, startup) = PgClient::connect_auth(
            &rt,
            &[("user", "repl_ro_guard"), ("replication", "database")],
            "secret",
            None,
        )
        .await;
        assert!(!has_tag(&startup, b'E'));
        assert!(has_tag(
            &repl
                .q("BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ")
                .await,
            b'C'
        ));
        repl.err_q("INSERT INTO repl_guard_t (id) VALUES (1)", "25006")
            .await;
        assert!(has_tag(&repl.q("ROLLBACK").await, b'C'));
        assert!(has_tag(
            &repl
                .q("BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ")
                .await,
            b'C'
        ));
        repl.err_q("COPY repl_guard_t (id) FROM STDIN", "0A000")
            .await;
        assert!(has_tag(&repl.q("ROLLBACK").await, b'C'));
        repl.close().await;
    }

    #[tokio::test]
    async fn pgtx_drops_execution_permit_on_flush() {
        let rt = RedDBRuntime::mem();
        rt.configure_execution_admission(1, 0, 100);
        let admission = rt.execution_admission();
        let permit = admission.acquire().await.unwrap();
        assert_eq!(admission.active(), 1);
        let (sink, mut reader) = tokio::io::duplex(4096);
        let mut tx = transport::PgTx::new_for_test(sink);
        tx.set_permit(Some(permit));
        assert!(tx.permit.is_some());
        tx.write_buf.extend_from_slice(b"Z\0\0\0\x05I");
        tx.flush_buf().await.unwrap();
        assert!(
            tx.permit.is_none(),
            "PgTx::flush_buf must drop ExecutionPermit before socket I/O"
        );
        assert_eq!(admission.active(), 0);
        let mut out = [0u8; 6];
        reader.read_exact(&mut out).await.unwrap();
        assert_eq!(&out, b"Z\0\0\0\x05I");
    }
}
