//! Local client-to-server Vault flows; no external services or opt-in environment flags.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use reddb::auth::policies::Policy;
use reddb::auth::store::PrincipalRef;
use reddb::auth::{AuthConfig, AuthStore, Role, UserId};
use reddb::health::HealthProvider;
use reddb::storage::{DeployProfile, StoragePackaging, StorageProfileSelection};
use reddb::wire::redwire::start_redwire_listener_on;
use reddb::{RedDBOptions, RedDBRuntime};
use reddb_client::redwire::{Auth, ConnectOptions, RedWireClient};
use reddb_client::{QueryResult, ValueOut};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::timeout;

const VAULT_PASSWORD: &str = "minha senha arbitrária ' com espaços";
const LOGIN_PASSWORD: &str = "synthetic-login-password";
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

struct Server {
    address: SocketAddr,
    runtime: Arc<RedDBRuntime>,
    auth: Option<Arc<AuthStore>>,
    listener: JoinHandle<()>,
}

fn runtime(path: &Path) -> RedDBRuntime {
    let options = RedDBOptions::persistent(path)
        .with_storage_profile(StorageProfileSelection {
            deploy_profile: DeployProfile::Embedded,
            packaging: StoragePackaging::OperationalDirectory,
            replica_count: 0,
            managed_backup: false,
            wal_retention: false,
        })
        .expect("operational storage profile");
    RedDBRuntime::with_options(options).expect("persistent runtime")
}

impl Server {
    async fn start(path: &Path, unlock: bool) -> Self {
        let runtime = Arc::new(runtime(path));
        let auth = unlock.then(|| {
            let auth = Arc::new(
                AuthStore::with_vault_passphrase(
                    AuthConfig { enabled: true, vault_enabled: true, ..AuthConfig::default() },
                    runtime.db().store().pager().expect("paged store").clone(),
                    VAULT_PASSWORD,
                )
                .expect("unlock with arbitrary password"),
            );
            if !auth.is_bootstrapped() {
                auth.bootstrap("admin", LOGIN_PASSWORD).expect("bootstrap");
                let policy = Policy::from_json_str(
                    r#"{"id":"first-admin","version":1,"statements":[{"effect":"allow","actions":["*"],"resources":["*"]}]}"#,
                )
                .expect("bootstrap policy");
                auth.put_policy(policy).expect("put bootstrap policy");
                auth.attach_policy(PrincipalRef::User(UserId::platform("admin")), "first-admin")
                    .expect("first admin grant");
            }
            auth.ensure_vault_secret_key();
            runtime.set_auth_store(Arc::clone(&auth));
            auth
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("addr");
        let rt_listener = Arc::clone(&runtime);
        let listener = tokio::spawn(async move {
            start_redwire_listener_on(listener, rt_listener)
                .await
                .expect("RedWire listener");
        });
        Self {
            address,
            runtime,
            auth,
            listener,
        }
    }

    async fn connect(&self, auth: Auth) -> RedWireClient {
        timeout(
            REQUEST_TIMEOUT,
            RedWireClient::connect(
                ConnectOptions::new(self.address.ip().to_string(), self.address.port())
                    .with_auth(auth),
            ),
        )
        .await
        .expect("handshake deadline")
        .expect("authenticated client")
    }

    async fn basic(&self, user: &str) -> RedWireClient {
        self.connect(Auth::Basic {
            user: user.into(),
            pass: LOGIN_PASSWORD.into(),
        })
        .await
    }

    async fn tenant_client(&self, tenant: &str, user: &str) -> RedWireClient {
        let session = self
            .auth
            .as_ref()
            .expect("unlocked auth")
            .authenticate_in_tenant(Some(tenant), user, LOGIN_PASSWORD)
            .expect("tenant login");
        self.connect(Auth::Bearer(session.token)).await
    }

    async fn wait_for_connections(&self, count: usize) {
        timeout(REQUEST_TIMEOUT, async {
            let target = count.to_string();
            while self
                .runtime
                .health()
                .diagnostics
                .get("runtime.active_connections")
                != Some(&target)
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("disconnected sessions release their runtime leases");
    }

    async fn stop(mut self) {
        self.wait_for_connections(0).await;
        self.listener.abort();
        let _ = (&mut self.listener).await;
        self.runtime
            .checkpoint()
            .expect("checkpoint before restart");
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.listener.abort();
    }
}

async fn query(client: &mut RedWireClient, sql: &str) -> QueryResult {
    timeout(REQUEST_TIMEOUT, client.query(sql))
        .await
        .expect("query deadline")
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

async fn value(client: &mut RedWireClient, sql: &str) -> ValueOut {
    query(client, sql)
        .await
        .rows
        .first()
        .and_then(|row| row.iter().find(|(n, _)| n == "value"))
        .expect("value column")
        .1
        .clone()
}

async fn denied(client: &mut RedWireClient, sql: &str, reason: &str) {
    let err = timeout(REQUEST_TIMEOUT, client.query(sql))
        .await
        .expect("denied query deadline")
        .expect_err("operation must be denied");
    assert!(err.to_string().contains(reason), "{sql}: {err}");
}

async fn grant(client: &mut RedWireClient, id: &str, actions: &str, resource: &str, user: &str) {
    query(
        client,
        &format!(r#"CREATE POLICY '{id}' AS '{{"id":"{id}","version":1,"statements":[{{"effect":"allow","actions":{actions},"resources":["{resource}"]}}]}}'"#),
    )
    .await;
    query(client, &format!("ATTACH POLICY '{id}' TO USER {user}")).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_queries_use_prefix_secrets_without_revealing_them_and_grants_are_revocable() {
    let dir = tempfile::tempdir().expect("dir");
    let server = Server::start(&dir.path().join("permissions.rdb"), true).await;
    let mut admin = server.basic("admin").await;
    for sql in [
        "CREATE USER reader PASSWORD 'synthetic-login-password' ROLE read",
        "CREATE VAULT app",
        "VAULT PUT app.a.b.c.token = 'synthetic-allowed'",
        "VAULT PUT app.a.b.cx.token = 'synthetic-outside'",
        "CREATE TABLE probes (id INT, token TEXT)",
        "INSERT INTO probes (id, token) VALUES (1, 'synthetic-allowed'), (2, 'synthetic-outside')",
    ] {
        query(&mut admin, sql).await;
    }

    let mut reader = server.basic("reader").await;
    assert_eq!(
        value(&mut reader, "SELECT $secrets.app.a.b.c.token AS value").await,
        ValueOut::Null
    );
    denied(&mut reader, "VAULT REVEAL app.a.b.c.token", "vault:reveal").await;

    grant(&mut admin, "query-access", r#"["select"]"#, "*", "reader").await;
    grant(
        &mut admin,
        "prefix-use",
        r#"["vault:use"]"#,
        "vault:app.a.b.c.*",
        "reader",
    )
    .await;
    query(
        &mut admin,
        "VAULT PUT app.a.b.c.future = 'synthetic-allowed'",
    )
    .await;
    for key in ["token", "future"] {
        assert_eq!(
            value(
                &mut reader,
                &format!("SELECT $secrets.app.a.b.c.{key} AS value")
            )
            .await,
            ValueOut::String("***".into())
        );
    }
    let selected = query(&mut reader, "SELECT id, LENGTH($secrets.app.a.b.c.token) AS value FROM probes WHERE token = $secrets.app.a.b.c.token").await;
    assert_eq!(
        selected.rows,
        vec![vec![
            ("id".into(), ValueOut::Integer(1)),
            ("value".into(), ValueOut::String("***".into()))
        ]]
    );
    assert!(!format!("{selected:?}").contains("synthetic-allowed"));
    assert_eq!(
        value(&mut reader, "SELECT $secrets.app.a.b.cx.token AS value").await,
        ValueOut::Null
    );
    denied(&mut reader, "VAULT REVEAL app.a.b.c.token", "vault:reveal").await;

    grant(
        &mut admin,
        "prefix-reveal",
        r#"["vault:reveal"]"#,
        "vault:app.a.b.c.*",
        "reader",
    )
    .await;
    assert_eq!(
        value(&mut reader, "VAULT REVEAL app.a.b.c.token").await,
        ValueOut::String("synthetic-allowed".into())
    );
    query(
        &mut admin,
        "VAULT ROTATE app.a.b.c.token = 'synthetic-rotated'",
    )
    .await;
    denied(
        &mut reader,
        "VAULT REVEAL app.a.b.c.token VERSION 1",
        "vault:reveal_history",
    )
    .await;

    grant(
        &mut admin,
        "prefix-history",
        r#"["vault:reveal_history"]"#,
        "vault:app.a.b.c.*",
        "reader",
    )
    .await;
    assert_eq!(
        value(&mut reader, "VAULT REVEAL app.a.b.c.token VERSION 1").await,
        ValueOut::String("synthetic-allowed".into())
    );

    query(&mut admin, "DETACH POLICY 'prefix-reveal' FROM USER reader").await;
    denied(&mut reader, "VAULT REVEAL app.a.b.c.token", "vault:reveal").await;
    query(&mut admin, "DETACH POLICY 'prefix-use' FROM USER reader").await;
    assert_eq!(
        value(&mut reader, "SELECT $secrets.app.a.b.c.token AS value").await,
        ValueOut::Null
    );

    reader.close().await.expect("close");
    admin.close().await.expect("close");
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tenant_owner_grants_a_bare_local_username_without_granting_other_tenants() {
    let dir = tempfile::tempdir().expect("dir");
    let server = Server::start(&dir.path().join("tenants.rdb"), true).await;
    let auth = server.auth.as_ref().expect("auth");
    auth.create_user("a", LOGIN_PASSWORD, Role::Read)
        .expect("platform reader");
    for tenant in ["acme", "globex"] {
        auth.create_user_in_tenant(Some(tenant), "a", LOGIN_PASSWORD, Role::Read)
            .expect("tenant reader");
        auth.create_user_in_tenant(Some(tenant), "owner", LOGIN_PASSWORD, Role::Admin)
            .expect("tenant owner");
        let id = format!("{tenant}-owner");
        let mut p = Policy::from_json_str(&format!(r#"{{"id":"{id}","version":1,"statements":[{{"effect":"allow","actions":["*"],"resources":["*"]}}]}}"#)).expect("policy");
        p.tenant = Some(tenant.into());
        auth.put_policy(p).expect("put");
        auth.attach_policy(
            PrincipalRef::User(UserId::from_parts(Some(tenant), "owner")),
            &id,
        )
        .expect("attach");
    }

    let mut admin = server.basic("admin").await;
    query(&mut admin, "CREATE VAULT app").await;
    query(&mut admin, "VAULT PUT app.a.b.c.token = 'platform-value'").await;
    let mut owner = server.tenant_client("acme", "owner").await;
    let mut other_owner = server.tenant_client("globex", "owner").await;
    query(&mut owner, "VAULT PUT app.a.b.c.token = 'acme-value'").await;
    query(
        &mut other_owner,
        "VAULT PUT app.a.b.c.token = 'globex-value'",
    )
    .await;

    grant(&mut owner, "local-query", r#"["select"]"#, "*", "a").await;
    grant(
        &mut owner,
        "local-use",
        r#"["vault:use"]"#,
        "vault:app.a.b.c.*",
        "a",
    )
    .await;
    denied(
        &mut owner,
        "ATTACH POLICY 'local-use' TO USER globex.a",
        "across tenants",
    )
    .await;

    let mut local = server.tenant_client("acme", "a").await;
    let mut other = server.tenant_client("globex", "a").await;
    let mut platform = server.basic("a").await;
    assert_eq!(
        value(&mut platform, "SELECT CURRENT_TENANT() AS value").await,
        ValueOut::Null
    );
    assert_eq!(
        value(&mut local, "SELECT $secrets.app.a.b.c.token AS value").await,
        ValueOut::String("***".into())
    );
    for (scope, client) in [("globex", &mut other), ("platform", &mut platform)] {
        assert_eq!(
            value(client, "SELECT $secrets.app.a.b.c.token AS value").await,
            ValueOut::Null,
            "{scope}"
        );
    }
    assert_eq!(
        value(
            &mut local,
            "SELECT $secrets.platform.app.a.b.c.token AS value"
        )
        .await,
        ValueOut::Null
    );
    denied(&mut local, "VAULT REVEAL app.a.b.c.token", "vault:reveal").await;

    grant(
        &mut owner,
        "local-reveal",
        r#"["vault:reveal"]"#,
        "vault:app.a.b.c.*",
        "a",
    )
    .await;
    assert_eq!(
        value(&mut local, "VAULT REVEAL app.a.b.c.token").await,
        ValueOut::String("acme-value".into())
    );
    assert_eq!(
        value(&mut other_owner, "VAULT REVEAL app.a.b.c.token").await,
        ValueOut::String("globex-value".into())
    );
    assert_eq!(
        value(&mut admin, "VAULT REVEAL app.a.b.c.token").await,
        ValueOut::String("platform-value".into())
    );

    for c in [local, other, platform, owner, other_owner, admin] {
        c.close().await.expect("close");
    }
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_connections_have_independent_vault_transactions_and_disconnect_rolls_back() {
    let dir = tempfile::tempdir().expect("dir");
    let server = Server::start(&dir.path().join("transactions.rdb"), true).await;
    let mut writer = server.basic("admin").await;
    let mut observer = server.basic("admin").await;
    query(&mut writer, "SET SECRET token = 'original'").await;
    query(&mut writer, "BEGIN").await;
    query(&mut writer, "SET SECRET token = 'pending'").await;
    assert_eq!(
        value(&mut writer, "VAULT REVEAL red.vault.token").await,
        ValueOut::String("pending".into())
    );
    assert_eq!(
        value(&mut observer, "VAULT REVEAL red.vault.token").await,
        ValueOut::String("original".into())
    );

    query(&mut observer, "BEGIN").await;
    query(&mut observer, "SET SECRET separate = 'other-transaction'").await;
    query(&mut observer, "ROLLBACK").await;

    query(&mut writer, "SAVEPOINT before_change").await;
    query(&mut writer, "SET SECRET token = 'discarded'").await;
    query(&mut writer, "ROLLBACK TO SAVEPOINT before_change").await;
    assert_eq!(
        value(&mut writer, "VAULT REVEAL red.vault.token").await,
        ValueOut::String("pending".into())
    );
    query(&mut writer, "COMMIT").await;
    assert_eq!(
        value(&mut observer, "VAULT REVEAL red.vault.token").await,
        ValueOut::String("pending".into())
    );
    assert_eq!(
        value(&mut observer, "SELECT $secrets.default.separate AS value").await,
        ValueOut::Null
    );

    query(&mut writer, "BEGIN").await;
    query(&mut writer, "SET SECRET token = 'abandoned'").await;
    drop(writer);
    server.wait_for_connections(1).await;
    let mut reused = server.basic("admin").await;
    query(&mut reused, "BEGIN").await;
    assert_eq!(
        value(&mut reused, "VAULT REVEAL red.vault.token").await,
        ValueOut::String("pending".into())
    );
    query(&mut reused, "COMMIT").await;
    assert_eq!(
        query(&mut observer, "VAULT HISTORY red.vault.token")
            .await
            .rows
            .len(),
        2
    );
    reused.close().await.expect("close");
    observer.close().await.expect("close");
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_admission_preserves_capacity_without_consuming_embedded_pool_slots() {
    let dir = tempfile::tempdir().expect("dir");
    let server = Server::start(&dir.path().join("capacity.rdb"), false).await;
    let mut clients = Vec::new();
    for _ in 0..65 {
        let mut c = server.connect(Auth::Anonymous).await;
        query(&mut c, "SELECT 1").await;
        clients.push(c);
    }
    let embedded = server.runtime.acquire().expect("embedded pool available");
    server.wait_for_connections(66).await;
    for c in clients {
        c.close().await.expect("close");
    }
    server.wait_for_connections(1).await;
    drop(embedded);
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_bootstrap_password_sealed_restart_and_unlocked_client_round_trip() {
    use std::io::Write;
    use std::process::{Command, Stdio};

    let dir = tempfile::tempdir().expect("dir");
    let path = dir.path().join("password.rdb");
    let mut bootstrap = Command::new(env!("CARGO_BIN_EXE_red"))
        .args([
            "bootstrap",
            "--vault",
            "--username",
            "admin",
            "--password-stdin",
            "--json",
            "--path",
        ])
        .arg(&path)
        .env("REDDB_VAULT_PASSPHRASE", VAULT_PASSWORD)
        .env_remove("REDDB_VAULT_PASSPHRASE_FILE")
        .env_remove("REDDB_CERTIFICATE")
        .env_remove("REDDB_CERTIFICATE_FILE")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("bootstrap CLI");
    bootstrap
        .stdin
        .take()
        .expect("stdin")
        .write_all(format!("{LOGIN_PASSWORD}\n").as_bytes())
        .expect("write");
    let output = bootstrap.wait_with_output().expect("bootstrap output");
    assert!(
        output.status.success(),
        "bootstrap: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("UTF-8");
    assert!(!stdout.contains(VAULT_PASSWORD) && !stdout.contains(LOGIN_PASSWORD));

    let server = Server::start(&path, true).await;
    let mut admin = server.basic("admin").await;
    query(&mut admin, "CREATE VAULT app").await;
    query(
        &mut admin,
        "VAULT PUT app.token = 'synthetic-persisted-value'",
    )
    .await;
    assert_eq!(
        value(&mut admin, "SELECT $secrets.app.token AS value").await,
        ValueOut::String("***".into())
    );
    admin.close().await.expect("close");
    server.stop().await;

    let sealed = Server::start(&path, false).await;
    let mut anon = sealed.connect(Auth::Anonymous).await;
    assert_eq!(
        value(&mut anon, "SELECT $secrets.app.token AS value").await,
        ValueOut::Null
    );
    denied(&mut anon, "VAULT REVEAL app.token", "sealed").await;
    anon.close().await.expect("close");
    sealed.stop().await;

    {
        let rt = runtime(&path);
        assert!(AuthStore::with_vault_passphrase(
            AuthConfig::default(),
            rt.db().store().pager().expect("pager").clone(),
            "wrong-password"
        )
        .is_err());
    }
    let unlocked = Server::start(&path, true).await;
    let mut admin = unlocked.basic("admin").await;
    assert_eq!(
        value(&mut admin, "VAULT REVEAL app.token").await,
        ValueOut::String("synthetic-persisted-value".into())
    );
    assert_eq!(
        query(&mut admin, "VAULT HISTORY app.token")
            .await
            .rows
            .len(),
        1
    );
    admin.close().await.expect("close");
    unlocked.stop().await;
}
