package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func netbirdPeerDatabase(t *testing.T) (context.Context, *pgx.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	dsn := os.Getenv("REDDB_TEST_DSN")
	if dsn == "" {
		dsn = fmt.Sprintf("postgres://reddb@127.0.0.1:%s/reddb?sslmode=disable", os.Getenv("PGPORT"))
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	config.DefaultQueryExecMode = pgx.QueryExecModeDescribeExec
	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close(ctx) })
	for _, query := range []string{
		"DROP TABLE IF EXISTS nb_peer_connections",
		"DROP TABLE IF EXISTS nb_peers",
		"DROP TABLE IF EXISTS nb_management_instances",
		"CREATE TABLE nb_peer_connections (peer_id TEXT PRIMARY KEY, account_id TEXT, instance_id TEXT, session_started_at BIGINT, last_seen TIMESTAMPTZ)",
		"CREATE TABLE nb_peers (id TEXT PRIMARY KEY, account_id TEXT)",
		"CREATE TABLE nb_management_instances (id TEXT PRIMARY KEY, last_seen TIMESTAMPTZ)",
		"INSERT INTO nb_peers (id,account_id) VALUES ('peer-1','account'),('peer-2','account')",
	} {
		if _, err := conn.Exec(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	return ctx, conn
}

func TestNetBirdReadOnlySnapshot(t *testing.T) {
	ctx, conn := netbirdPeerDatabase(t)
	writer, err := pgx.ConnectConfig(ctx, conn.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close(ctx)

	// NetBird 0.84.1 network_map_db/pgsql/pg_store.go opens this snapshot.
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	readCount := func(want int) {
		t.Helper()
		var count int
		err := tx.QueryRow(ctx, "SELECT count(*) FROM nb_peers WHERE account_id=$1", "account").Scan(&count)
		if err != nil || count != want {
			t.Fatalf("snapshot count = %d, want %d: %v", count, want, err)
		}
	}
	readCount(2)
	plan, err := tx.Query(ctx, "EXPLAIN ANALYZE SELECT count(*) FROM nb_peers", pgx.QueryExecModeSimpleProtocol)
	if err != nil {
		t.Fatalf("read-only EXPLAIN ANALYZE: %v", err)
	}
	if !plan.Next() {
		t.Fatalf("read-only EXPLAIN ANALYZE did not return a plan: %v", plan.Err())
	}
	plan.Close()
	if err := plan.Err(); err != nil {
		t.Fatalf("read-only EXPLAIN ANALYZE: %v", err)
	}
	if _, err := writer.Exec(ctx, "INSERT INTO nb_peers VALUES ($1, $2)", "peer-3", "account"); err != nil {
		t.Fatal(err)
	}
	readCount(2)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	tx, err = conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	readCount(3)
	_, err = tx.Exec(ctx, "INSERT INTO nb_peers VALUES ($1, $2)", "peer-4", "account")
	var pgError *pgconn.PgError
	if !errors.As(err, &pgError) || pgError.Code != "25006" {
		t.Fatalf("read-only extended INSERT: %v", err)
	}
	err = tx.QueryRow(ctx, "SELECT count(*) FROM nb_peers").Scan(new(int))
	if !errors.As(err, &pgError) || pgError.Code != "25P02" {
		t.Fatalf("read after rejected INSERT: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "INSERT INTO nb_peers VALUES ($1, $2)", "peer-4", "account"); err != nil {
		t.Fatalf("write after rollback: %v", err)
	}
}

func TestNetBirdNetworkMapGroups(t *testing.T) {
	ctx, conn := netbirdPeerDatabase(t)
	for _, statement := range []string{
		"DROP TABLE IF EXISTS nb_group_peers",
		"DROP TABLE IF EXISTS nb_groups",
		"CREATE TABLE nb_groups (id TEXT PRIMARY KEY, account_id TEXT, name TEXT, public_id TEXT, resources JSONB)",
		"CREATE TABLE nb_group_peers (group_id TEXT, peer_id TEXT, PRIMARY KEY (group_id, peer_id))",
		`INSERT INTO nb_group_peers (group_id, peer_id) VALUES
			('a','peer-1'), ('a','peer,2'), ('z','invisible')`,
	} {
		if _, err := conn.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := conn.Exec(ctx, `INSERT INTO nb_groups (id, account_id, name, public_id, resources) VALUES
		('a','account','Network admins',NULL,$1),
		('b','account','Empty group','b-public',$1),
		('z','other','Hidden group',NULL,$1)`, json.RawMessage("[]")); err != nil {
		t.Fatal(err)
	}
	// NetBird 0.84.1 management/internals/network_map_db/pgsql/group.go
	// reads this projection with pgx and collects peers directly as []string.
	const groups = `SELECT id, name, public_id, resources,
		(SELECT array_agg(nb_group_peers.peer_id) FROM nb_group_peers
		 WHERE nb_group_peers.group_id = nb_groups.id) AS peers
		FROM nb_groups WHERE account_id=$1 ORDER BY nb_groups.id`
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	assertPeers := func(want []string) {
		t.Helper()
		rows, err := tx.Query(ctx, groups, "account")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for _, wantID := range []string{"a", "b"} {
			if !rows.Next() {
				t.Fatalf("missing group %s: %v", wantID, rows.Err())
			}
			var id, name string
			var publicID *string
			var resources []byte
			var peers []string
			if err := rows.Scan(&id, &name, &publicID, &resources, &peers); err != nil {
				t.Fatal(err)
			}
			slices.Sort(peers)
			if id != wantID || string(resources) != "[]" ||
				(id == "a" && (publicID != nil || !slices.Equal(peers, want))) ||
				(id == "b" && (publicID == nil || *publicID != "b-public" || peers != nil)) {
				t.Fatalf("group %s read as %s, public=%v resources=%s peers=%v", wantID, id, publicID, resources, peers)
			}
		}
		if rows.Next() || rows.Err() != nil {
			t.Fatalf("unexpected group outside account: %v", rows.Err())
		}
	}
	assertPeers([]string{"peer,2", "peer-1"})
	writer, err := pgx.ConnectConfig(ctx, conn.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close(ctx)
	if _, err = writer.Exec(ctx, "INSERT INTO nb_group_peers (group_id, peer_id) VALUES ('a','peer-3')"); err != nil {
		t.Fatal(err)
	}
	assertPeers([]string{"peer,2", "peer-1"})
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	tx, err = conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	assertPeers([]string{"peer,2", "peer-1", "peer-3"})
}

func TestNetBirdNetworkMapRouters(t *testing.T) {
	ctx, conn := netbirdPeerDatabase(t)
	for _, statement := range []string{
		`CREATE TABLE nb_network_routers (
			public_id text PRIMARY KEY, peer text, network_id text, masquerade boolean,
			"metric" bigint, enabled boolean, peer_groups text, account_id text
		)`,
		`CREATE TABLE nb_router_group_peers (account_id text, group_id text, peer_id text)`,
		`INSERT INTO nb_network_routers VALUES
			('group-router',NULL,'network',true,9999,true,'["g,1","g,1",null]','account'),
			('direct-router','direct','network',false,9999,true,'[]','account'),
			('null-router',NULL,'network',false,9999,false,NULL,'account'),
			('different-account',NULL,'another',true,9999,true,'["g,1"]','other')`,
		`INSERT INTO nb_router_group_peers VALUES ('account','g,1','peer,1'), ('account','g,1','peer-2'),
			('account','irrelevant','different-group'), ('other','g,1','different-account')`,
	} {
		if _, err := conn.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}

	// NetBird 0.84.1 management/internals/network_map_db/pgsql/network_router.go.
	const query = `SELECT public_id, peer, network_id, masquerade, metric, enabled, peer_groups, (
		SELECT array_agg(gp.peer_id) FROM nb_router_group_peers gp
		WHERE gp.account_id=$1 AND gp.group_id IN (SELECT json_array_elements_text(peer_groups::json))
	) AS peers_via_groups FROM nb_network_routers WHERE account_id=$1`
	type router struct {
		PublicID       string
		Peer           *string
		NetworkID      string
		Masquerade     bool
		Metric         int64
		Enabled        bool
		PeerGroups     *string
		PeersViaGroups []string
	}

	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, query, "account")
	if err != nil {
		t.Fatal(err)
	}
	routers, err := pgx.CollectRows(rows, pgx.RowToStructByName[router])
	if err != nil || len(routers) != 3 {
		t.Fatalf("read routers: %v, %v", routers, err)
	}
	for _, router := range routers {
		slices.Sort(router.PeersViaGroups)
		switch router.PublicID {
		case "group-router":
			if !slices.Equal(router.PeersViaGroups, []string{"peer,1", "peer-2"}) {
				t.Fatalf("router peers via groups: %v", router.PeersViaGroups)
			}
		case "direct-router":
			if router.Peer == nil || *router.Peer != "direct" || router.PeersViaGroups != nil {
				t.Fatalf("direct router: %+v", router)
			}
		case "null-router":
			if router.PeerGroups != nil || router.PeersViaGroups != nil {
				t.Fatalf("router with NULL group list: %+v", router)
			}
		default:
			t.Fatalf("unexpected router %q", router.PublicID)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestNetBirdNetworkMapJSONGroupArrays(t *testing.T) {
	ctx, conn := netbirdPeerDatabase(t)
	for _, statement := range []string{
		`CREATE TABLE nb_allowed_users (id text PRIMARY KEY, account_id text, blocked boolean,
			is_service_user boolean, auto_groups text)`,
		`INSERT INTO nb_allowed_users VALUES ('empty','account',false,false,NULL),
			('allowed','account',false,false,'["a,b","c"]'),
			('blocked','account',true,false,'["blocked"]'),
			('service','account',false,true,'["service"]')`,
		`CREATE TABLE nb_map_services (domain text PRIMARY KEY, account_id text, enabled boolean,
			private boolean, access_groups text, proxy_cluster text)`,
		`INSERT INTO nb_map_services VALUES ('internal.test','account',true,true,'["a,b","c"]','proxy')`,
	} {
		if _, err := conn.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}

	const users = `SELECT id, ARRAY (SELECT json_array_elements_text(auto_groups::json)) AS auto_groups
		FROM nb_allowed_users WHERE account_id=$1 AND NOT blocked AND NOT is_service_user ORDER BY id DESC`
	rows, err := conn.Query(ctx, users, "account")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for _, want := range []struct {
		id     string
		groups []string
	}{{"empty", []string{}}, {"allowed", []string{"a,b", "c"}}} {
		var id string
		var groups []string
		if !rows.Next() {
			t.Fatalf("missing user %q: %v", want.id, rows.Err())
		}
		if err := rows.Scan(&id, &groups); err != nil || id != want.id || groups == nil || !slices.Equal(groups, want.groups) {
			t.Fatalf("user %q: %s %v, %v", want.id, id, groups, err)
		}
	}
	if rows.Next() || rows.Err() != nil {
		t.Fatalf("unexpected allowed user row: %v", rows.Err())
	}

	const services = `SELECT enabled, private,
		ARRAY (SELECT json_array_elements_text(access_groups::json)) AS access_groups, proxy_cluster, domain
		FROM nb_map_services WHERE account_id=$1`
	var enabled, private bool
	var groups []string
	var proxy, domain string
	err = conn.QueryRow(ctx, services, "account").Scan(&enabled, &private, &groups, &proxy, &domain)
	if err != nil || !enabled || !private || !slices.Equal(groups, []string{"a,b", "c"}) ||
		proxy != "proxy" || domain != "internal.test" {
		t.Fatalf("service = %v %v %v %q %q: %v", enabled, private, groups, proxy, domain, err)
	}
}

func TestNetBirdProxyTargetedDomainResources(t *testing.T) {
	ctx, conn := netbirdPeerDatabase(t)
	for _, table := range []struct {
		name string
		ddl  string
	}{
		{"services", "CREATE TABLE services (id text PRIMARY KEY, account_id text, enabled boolean, terminated boolean)"},
		{"targets", "CREATE TABLE targets (id text PRIMARY KEY, service_id text, target_id text, enabled boolean, target_type text)"},
	} {
		if _, err := conn.Exec(ctx, table.ddl); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if _, err := conn.Exec(ctx, "DROP TABLE "+table.name); err != nil {
				t.Error(err)
			}
		})
	}
	for _, statement := range []string{
		`INSERT INTO services (id, account_id, enabled, terminated) VALUES
			('null','account',TRUE,NULL), ('false','account',TRUE,FALSE), ('true','account',TRUE,TRUE)`,
		`INSERT INTO targets (id, service_id, target_id, enabled, target_type) VALUES
			('a','null','null-target',TRUE,'domain'), ('b','false','false-target',TRUE,'domain'),
			('c','true','true-target',TRUE,'domain')`,
	} {
		if _, err := conn.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}

	// NetBird 0.84.1 management/internals/network_map_db/pgsql/service.go.
	const query = `
	select t.target_id
	from targets as t
	join services as s on s.id = t.service_id
	where s.account_id=$1 and s.enabled and not coalesce(s.terminated, false)
	and t.enabled and t.target_type='domain' and t.target_id is not null
	`
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	readTargets := func(statement string, want []string) {
		t.Helper()
		rows, err := tx.Query(ctx, statement, "account")
		if err != nil {
			t.Fatal(err)
		}
		targets, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatal(err)
		}
		slices.Sort(targets)
		if !slices.Equal(targets, want) {
			t.Fatalf("proxy-targeted domains = %v, want %v", targets, want)
		}
	}
	readTargets(query, []string{"false-target", "null-target"})
	// If COALESCE itself returns NULL, its negation is still unknown.
	readTargets(strings.Replace(query, "s.terminated, false", "s.terminated, NULL", 1), []string{"false-target"})
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestNetBirdPeerSession(t *testing.T) {
	ctx, conn := netbirdPeerDatabase(t)
	// NetBird 0.84.1 UpsertPeerConnection, with fixture table names.
	const upsert = `WITH incoming (peer_id, account_id, instance_id, session_started_at) AS
		(VALUES (CAST($1 AS TEXT), CAST($2 AS TEXT), CAST($3 AS TEXT), CAST($4 AS BIGINT)))
		INSERT INTO nb_peer_connections (peer_id, account_id, instance_id, session_started_at, last_seen)
		SELECT incoming.peer_id, incoming.account_id, incoming.instance_id, incoming.session_started_at, CURRENT_TIMESTAMP
		FROM incoming JOIN nb_peers ON nb_peers.id = incoming.peer_id AND nb_peers.account_id = incoming.account_id WHERE true
		ON CONFLICT (peer_id) DO UPDATE SET instance_id = excluded.instance_id,
			session_started_at = excluded.session_started_at, last_seen = CURRENT_TIMESTAMP
		WHERE nb_peer_connections.session_started_at < excluded.session_started_at`
	for _, tc := range []struct {
		peer, account, instance string
		session, want           int64
	}{
		{"peer-1", "account", "first", 100, 1},
		{"peer-1", "account", "new", 200, 1},
		{"peer-1", "account", "stale", 150, 0},
		{"peer-1", "account", "other", 200, 0},
		{"peer-1", "wrong", "other", 300, 0},
		{"missing", "account", "other", 300, 0},
	} {
		tag, err := conn.Exec(ctx, upsert, tc.peer, tc.account, tc.instance, tc.session)
		if err != nil || tag.String() != fmt.Sprintf("INSERT 0 %d", tc.want) {
			t.Fatalf("upsert %+v: %q, %v", tc, tag, err)
		}
	}
	var instance string
	var session int64
	var lastSeen time.Time
	if err := conn.QueryRow(ctx, "SELECT instance_id, session_started_at, last_seen FROM nb_peer_connections WHERE peer_id = $1", "peer-1").Scan(&instance, &session, &lastSeen); err != nil {
		t.Fatal(err)
	}
	if instance != "new" || session != 200 || time.Since(lastSeen) > time.Minute {
		t.Fatalf("stored session: %s, %d, %s", instance, session, lastSeen)
	}

	// NetBird's re-registration permits an equal session and submits a
	// batch. Exercise one conflict and one new row in the same statement.
	batch := strings.Replace(upsert, "CAST($4 AS BIGINT)))", "CAST($4 AS BIGINT)), (CAST($5 AS TEXT), CAST($6 AS TEXT), CAST($7 AS TEXT), CAST($8 AS BIGINT)))", 1)
	batch = strings.Replace(batch, "session_started_at < excluded", "session_started_at <= excluded", 1)
	tag, err := conn.Exec(ctx, batch, "peer-1", "account", "reconnected", int64(200), "peer-2", "account", "second", int64(100))
	if err != nil || tag.String() != "INSERT 0 2" {
		t.Fatalf("batch: %q, %v", tag, err)
	}
	_, err = conn.Exec(ctx, batch, "peer-1", "account", "rolled-back", int64(300), "peer-1", "account", "duplicate", int64(400))
	if err == nil {
		t.Fatal("duplicate conflict targets must abort the batch")
	}
	for _, tc := range []struct {
		peer, instance string
		session        int64
	}{{"peer-1", "reconnected", 200}, {"peer-2", "second", 100}} {
		err := conn.QueryRow(ctx, "SELECT instance_id, session_started_at FROM nb_peer_connections WHERE peer_id = $1", tc.peer).Scan(&instance, &session)
		if err != nil || instance != tc.instance || session != tc.session {
			t.Fatalf("stored session for %s: %q, %d, %v", tc.peer, instance, session, err)
		}
	}

	other, err := pgx.ConnectConfig(ctx, conn.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close(ctx)
	start := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		<-start
		_, err := other.Exec(ctx, upsert, "peer-1", "account", "concurrent-newer", int64(400))
		done <- err
	}()
	close(start)
	_, olderErr := conn.Exec(ctx, upsert, "peer-1", "account", "concurrent-older", int64(300))
	if newerErr := <-done; olderErr != nil || newerErr != nil {
		t.Fatalf("concurrent upserts: older %v, newer %v", olderErr, newerErr)
	}
	err = conn.QueryRow(ctx, "SELECT instance_id, session_started_at FROM nb_peer_connections WHERE peer_id = $1", "peer-1").Scan(&instance, &session)
	if err != nil || instance != "concurrent-newer" || session != 400 {
		t.Fatalf("concurrent upserts stored %q, %d, %v", instance, session, err)
	}
}

func TestNetBirdInstanceHeartbeat(t *testing.T) {
	ctx, conn := netbirdPeerDatabase(t)
	if _, err := conn.Exec(ctx, "INSERT INTO nb_management_instances (id,last_seen) VALUES ('live',CURRENT_TIMESTAMP),('expired',$1)", time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	const heartbeat = "UPDATE nb_management_instances SET last_seen = CURRENT_TIMESTAMP WHERE id = $1 AND last_seen > (now() - make_interval(secs => $2))"
	for _, tc := range []struct {
		id   string
		want int64
	}{{"live", 1}, {"expired", 0}, {"absent", 0}} {
		tag, err := conn.Exec(ctx, heartbeat, tc.id, 30.0)
		if err != nil || tag.RowsAffected() != tc.want {
			t.Fatalf("heartbeat %s: %q, %v", tc.id, tag, err)
		}
	}
}

func TestNetBirdOrphanInstances(t *testing.T) {
	ctx, conn := netbirdPeerDatabase(t)
	const orphanQuery = `WITH RECURSIVE ids(id) AS (
		SELECT MIN(instance_id) FROM nb_peer_connections
		UNION ALL
		SELECT (SELECT MIN(instance_id) FROM nb_peer_connections WHERE instance_id > ids.id)
		FROM ids WHERE ids.id IS NOT NULL
	)
	SELECT id FROM ids WHERE id IS NOT NULL
	AND NOT EXISTS (SELECT 1 FROM nb_management_instances mi WHERE mi.id = ids.id)`
	check := func(want []string) {
		t.Helper()
		rows, err := conn.Query(ctx, orphanQuery)
		if err != nil {
			t.Fatal(err)
		}
		got, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("orphans: %v, %v, want %v", got, err, want)
		}
	}
	check(nil)
	for _, sql := range []string{
		"INSERT INTO nb_management_instances (id) VALUES ('live')",
		"INSERT INTO nb_peer_connections (peer_id,instance_id) VALUES ('a','live'),('b','z'),('c','z'),('d','a'),('e',NULL)",
	} {
		if _, err := conn.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	check([]string{"a", "z"})
}

func TestNetBirdPeerReadLocksOnlyPeer(t *testing.T) {
	ctx, conn := netbirdPeerDatabase(t)
	for _, sql := range []string{
		"INSERT INTO nb_management_instances (id,last_seen) VALUES ('live',CURRENT_TIMESTAMP)",
		"INSERT INTO nb_peer_connections (peer_id,account_id,instance_id,session_started_at,last_seen) VALUES ('peer-1','account','live',200,CURRENT_TIMESTAMP)",
	} {
		if _, err := conn.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)

	// takePeerWithConnection re-reads the stored peer and locks only its
	// row when Sync discovers a metadata change.
	const q = `SELECT nb_peers.*, pc.session_started_at AS conn_session_started_at,
		pc.last_seen AS conn_last_seen, mi.last_seen AS conn_instance_last_seen
		FROM nb_peers LEFT JOIN nb_peer_connections pc ON pc.peer_id = nb_peers.id
		LEFT JOIN nb_management_instances mi ON mi.id = pc.instance_id
		WHERE nb_peers.id = $1 LIMIT $2 FOR UPDATE OF "nb_peers"`
	var id, account string
	var session int64
	var lastSeen, heartbeat time.Time
	rows, err := tx.Query(ctx, q, "peer-1", int64(1))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var fieldNames []string
	for _, field := range rows.FieldDescriptions() {
		fieldNames = append(fieldNames, field.Name)
	}
	expected := []string{"id", "account_id", "conn_session_started_at", "conn_last_seen", "conn_instance_last_seen"}
	if !slices.Equal(fieldNames, expected) {
		t.Fatalf("locking read returned field names %v, want %v", fieldNames, expected)
	}
	if !rows.Next() {
		t.Fatalf("locking read did not return the peer: %v", rows.Err())
	}
	if err := rows.Scan(&id, &account, &session, &lastSeen, &heartbeat); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	if id != "peer-1" || account != "account" || session != 200 || lastSeen.IsZero() || heartbeat.IsZero() {
		t.Fatalf("locked peer: %s %s %d %s %s", id, account, session, lastSeen, heartbeat)
	}

	other, err := pgx.ConnectConfig(ctx, conn.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close(ctx)
	if _, err := other.Exec(ctx, "SELECT * FROM nb_peer_connections WHERE peer_id = 'peer-1' FOR UPDATE NOWAIT"); err != nil {
		t.Fatalf("connection row must remain available: %v", err)
	}
	const peerLock = "SELECT * FROM nb_peers WHERE id = 'peer-1' FOR UPDATE NOWAIT"
	_, err = other.Exec(ctx, peerLock)
	var pgError *pgconn.PgError
	if !errors.As(err, &pgError) || pgError.Code != "55P03" {
		t.Fatalf("peer row must be locked, got %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := other.Exec(ctx, peerLock); err != nil {
		t.Fatalf("peer lock must be released after commit: %v", err)
	}
}
