package store_test

import (
	"context"
	"errors"
	"fmt"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"net"
	"net/url"
	"os"
	"slices"
	"testing"
	"time"
)

func dsn(t *testing.T) string {
	t.Helper()
	raw := os.Getenv("REDDB_TEST_DSN")
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "postgres" || !net.ParseIP(u.Hostname()).IsLoopback() {
		t.Fatal("set REDDB_TEST_DSN to a fresh loopback postgres:// database")
	}
	return raw
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestCachedInsertAcrossSavepoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cfg, err := pgxpool.ParseConfig(dsn(t))
	must(t, err)
	cfg.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	must(t, err)
	defer pool.Close()
	_, err = pool.Exec(ctx, "CREATE TABLE pool_savepoints (id INTEGER PRIMARY KEY)")
	must(t, err)
	tx, err := pool.Begin(ctx)
	must(t, err)
	defer tx.Rollback(ctx)
	const insert = "INSERT INTO pool_savepoints(id) VALUES ($1)"
	_, err = tx.Exec(ctx, insert, int32(21))
	must(t, err)
	nested, err := tx.Begin(ctx)
	must(t, err)
	_, err = nested.Exec(ctx, insert, int32(22))
	must(t, err)
	must(t, nested.Rollback(ctx))
	must(t, tx.Commit(ctx))
	rows, err := pool.Query(ctx, "SELECT id FROM pool_savepoints ORDER BY id")
	must(t, err)
	defer rows.Close()
	var id int
	if !rows.Next() {
		t.Fatal("missing committed row")
	}
	must(t, rows.Scan(&id))
	if id != 21 || rows.Next() {
		t.Fatal("unexpected rows after savepoint rollback")
	}
	must(t, rows.Err())
}

type StoreRecord struct {
	ID   string `gorm:"type:text;primaryKey"`
	Name string `gorm:"type:text"`
}

func TestMigrateAndLock(t *testing.T) {
	db, err := gorm.Open(postgres.Open(dsn(t)), &gorm.Config{})
	must(t, err)
	raw, err := db.DB()
	must(t, err)
	defer raw.Close()
	m := db.Migrator()
	must(t, db.AutoMigrate(&StoreRecord{}))
	if !m.HasTable(&StoreRecord{}) {
		t.Fatal("migrated table absent")
	}
	if !m.HasColumn(&StoreRecord{}, "Name") || m.HasColumn(&StoreRecord{}, "absent_column") {
		t.Fatal("incorrect catalog column membership")
	}
	cols, err := m.ColumnTypes(&StoreRecord{})
	must(t, err)
	if len(cols) != 2 || cols[0].Name() != "id" || cols[1].Name() != "name" {
		t.Fatalf("unexpected schema: %v", cols)
	}
	if pk, ok := cols[0].PrimaryKey(); !ok || !pk {
		t.Fatal("id is missing primary-key metadata")
	}
	must(t, db.Create(&StoreRecord{"peer", "original"}).Error)
	must(t, db.AutoMigrate(&StoreRecord{}))
	a := db.Begin()
	must(t, a.Error)
	defer a.Rollback()
	var record StoreRecord
	must(t, a.Clauses(clause.Locking{Strength: "UPDATE"}).First(&record, "id = ?", "peer").Error)
	if record.Name != "original" {
		t.Fatal("second migration changed stored data")
	}
	b := db.Begin()
	must(t, b.Error)
	defer b.Rollback()
	err = b.Clauses(clause.Locking{Strength: "UPDATE", Options: "NOWAIT"}).First(&StoreRecord{}, "id = ?", "peer").Error
	var pg *pgconn.PgError
	if !errors.As(err, &pg) || pg.Code != "55P03" {
		t.Fatalf("second session: %v", err)
	}
	must(t, b.Rollback().Error)
	must(t, a.Model(&record).Update("name", "committed").Error)
	must(t, a.Commit().Error)
	record = StoreRecord{}
	must(t, db.Clauses(clause.Locking{Strength: "UPDATE", Options: "NOWAIT"}).First(&record, "id = ?", "peer").Error)
	if record.Name != "committed" {
		t.Fatal("lock owner update lost")
	}
}

func TestApplicationTimestamps(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn(t))
	must(t, err)
	defer pool.Close()
	_, err = pool.Exec(ctx, "CREATE TABLE app_times (id INTEGER PRIMARY KEY, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ)")
	must(t, err)
	created := time.Date(2001, 2, 3, 4, 5, 6, 123000000, time.UTC)
	updated := created.Add(24 * time.Hour)
	_, err = pool.Exec(ctx, "INSERT INTO app_times (id,created_at) VALUES ($1,$2)", int32(1), created)
	must(t, err)
	var got time.Time
	var changed *time.Time
	must(t, pool.QueryRow(ctx, "SELECT created_at,updated_at FROM app_times WHERE id=$1", int32(1)).Scan(&got, &changed))
	if !got.Equal(created) || changed != nil {
		t.Fatalf("insert timestamps: %v %v", got, changed)
	}
	_, err = pool.Exec(ctx, "UPDATE app_times SET updated_at=$1 WHERE id=$2", updated, int32(1))
	must(t, err)
	must(t, pool.QueryRow(ctx, "SELECT created_at,updated_at FROM app_times WHERE id=$1", int32(1)).Scan(&got, &changed))
	if !got.Equal(created) || changed == nil || !changed.Equal(updated) {
		t.Fatalf("updated timestamps: %v %v", got, changed)
	}
}

func TestForeignKeyIntegrity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn(t))
	must(t, err)
	defer pool.Close()
	exec := func(query string) { t.Helper(); _, err := pool.Exec(ctx, query); must(t, err) }
	checkViolation := func(err error) {
		t.Helper()
		var pg *pgconn.PgError
		if !errors.As(err, &pg) || pg.Code != "23503" {
			t.Fatalf("expected foreign key violation, got %v", err)
		}
	}
	exec("CREATE TABLE fk_accounts (id TEXT PRIMARY KEY)")
	exec("CREATE TABLE fk_keys (id TEXT PRIMARY KEY, account_id TEXT, CONSTRAINT fk_accounts_setup_keys_g FOREIGN KEY (account_id) REFERENCES fk_accounts(id))")
	_, err = pool.Exec(ctx, "INSERT INTO fk_keys (id,account_id) VALUES ('invalid','missing')")
	checkViolation(err)
	exec("INSERT INTO fk_accounts (id) VALUES ('a')")
	exec("INSERT INTO fk_keys (id,account_id) VALUES ('one','a'),('optional',NULL)")
	for _, query := range []string{"DELETE FROM fk_accounts WHERE id='a'", "UPDATE fk_accounts SET id='b' WHERE id='a'", "UPDATE fk_keys SET account_id='missing' WHERE id='one'"} {
		_, err = pool.Exec(ctx, query)
		checkViolation(err)
	}
	exec("DELETE FROM fk_keys WHERE id='one'")
	exec("DELETE FROM fk_accounts WHERE id='a'")
	// The parent may disappear between child insertion and commit.
	// Either the delete or the child's commit must lose this race.
	exec("INSERT INTO fk_accounts (id) VALUES ('racing')")
	tx, err := pool.Begin(ctx)
	must(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "INSERT INTO fk_keys (id,account_id) VALUES ('tentative','racing')")
	must(t, err)
	deleted := make(chan error, 1)
	go func() {
		_, err := pool.Exec(ctx, "DELETE FROM fk_accounts WHERE id='racing'")
		deleted <- err
	}()
	select {
	case err := <-deleted:
		if err == nil {
			checkViolation(tx.Commit(ctx))
		} else {
			checkViolation(err)
			must(t, tx.Commit(ctx))
		}
	case <-time.After(300 * time.Millisecond):
		// PostgreSQL holds a key-share lock until the child commits.
		must(t, tx.Commit(ctx))
		checkViolation(<-deleted)
	}
}

func TestDeleteCascade(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn(t))
	must(t, err)
	defer pool.Close()
	exec := func(q string) { t.Helper(); _, err := pool.Exec(ctx, q); must(t, err) }
	count := func(table string, expected int) {
		t.Helper()
		var n int
		must(t, pool.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&n))
		if n != expected {
			t.Fatalf("%s contains %d rows, expected %d", table, n, expected)
		}
	}
	exec("CREATE TABLE cascade_parent (id TEXT PRIMARY KEY)")
	exec("CREATE TABLE cascade_child (id TEXT PRIMARY KEY, ref TEXT, FOREIGN KEY(ref) REFERENCES cascade_parent(id) ON DELETE CASCADE)")
	exec("CREATE TABLE cascade_leaf (id TEXT PRIMARY KEY, ref TEXT, FOREIGN KEY(ref) REFERENCES cascade_child(id) ON DELETE CASCADE)")
	exec("CREATE TABLE cascade_guard (id TEXT PRIMARY KEY, ref TEXT, FOREIGN KEY(ref) REFERENCES cascade_leaf(id))")
	exec("INSERT INTO cascade_parent (id) VALUES ('one'),('keep')")
	exec("INSERT INTO cascade_child (id,ref) VALUES ('a','one'),('b','keep'),('c',NULL)")
	exec("INSERT INTO cascade_leaf (id,ref) VALUES ('z','a')")
	exec("INSERT INTO cascade_guard (id,ref) VALUES ('restrict','z')")
	_, err = pool.Exec(ctx, "DELETE FROM cascade_parent WHERE id='one'")
	var pg *pgconn.PgError
	if !errors.As(err, &pg) || pg.Code != "23503" {
		t.Fatalf("restricted cascade returned %v", err)
	}
	count("cascade_child", 3)
	count("cascade_leaf", 1)
	exec("DELETE FROM cascade_guard WHERE id='restrict'")
	tx, err := pool.Begin(ctx)
	must(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "DELETE FROM cascade_parent WHERE id='one'")
	must(t, err)
	must(t, tx.Rollback(ctx))
	count("cascade_child", 3)
	count("cascade_leaf", 1)
	result, err := pool.Exec(ctx, "DELETE FROM cascade_parent WHERE id='one'")
	must(t, err)
	if result.RowsAffected() != 1 {
		t.Fatalf("parent affected %d rows", result.RowsAffected())
	}
	count("cascade_parent", 1)
	count("cascade_child", 2)
	count("cascade_leaf", 0)
}

func TestCurrentTimestampDefault(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn(t))
	must(t, err)
	defer pool.Close()
	_, err = pool.Exec(ctx, "CREATE TABLE clock_defaults (id INT PRIMARY KEY, stamp TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP, label TEXT DEFAULT 'CURRENT_TIMESTAMP')")
	must(t, err)
	tx, err := pool.Begin(ctx)
	must(t, err)
	defer tx.Rollback(ctx)
	for _, id := range []int32{1, 2} {
		if id == 1 {
			_, err = tx.Exec(ctx, "INSERT INTO clock_defaults(id) VALUES ($1)", id)
		} else {
			_, err = tx.Exec(ctx, "INSERT INTO clock_defaults(id, stamp) VALUES ($1, CURRENT_TIMESTAMP)", id)
		}
		must(t, err)
		time.Sleep(20 * time.Millisecond)
	}
	must(t, tx.Commit(ctx))
	_, err = pool.Exec(ctx, "INSERT INTO clock_defaults(id) VALUES (3)")
	must(t, err)
	rows, err := pool.Query(ctx, "SELECT stamp,label FROM clock_defaults ORDER BY id")
	must(t, err)
	defer rows.Close()
	var stamps []time.Time
	for rows.Next() {
		var stamp time.Time
		var label string
		must(t, rows.Scan(&stamp, &label))
		if label != "CURRENT_TIMESTAMP" {
			t.Fatal("quoted default was evaluated")
		}
		stamps = append(stamps, stamp)
	}
	must(t, rows.Err())
	if len(stamps) != 3 || !stamps[0].Equal(stamps[1]) || !stamps[2].After(stamps[1]) {
		t.Fatalf("unexpected transaction defaults: %v", stamps)
	}
}

func TestUpsertReturning(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c, err := pgx.Connect(ctx, dsn(t))
	must(t, err)
	defer c.Close(ctx)
	_, err = c.Exec(ctx, "CREATE TABLE registration (id BIGSERIAL PRIMARY KEY, label TEXT)")
	must(t, err)
	const sql = "INSERT INTO registration (label,id) VALUES ($1,$2) ON CONFLICT (id) DO UPDATE SET label=excluded.label RETURNING id,label"
	desc, err := c.Prepare(ctx, "register", sql)
	must(t, err)
	if len(desc.ParamOIDs) != 2 || desc.ParamOIDs[0] != 25 || desc.ParamOIDs[1] != 20 || len(desc.Fields) != 2 || desc.Fields[0].DataTypeOID != 20 || desc.Fields[1].DataTypeOID != 25 {
		t.Fatalf("unexpected registration description: %v %v", desc.ParamOIDs, desc.Fields)
	}
	for _, label := range []string{"first", "second"} {
		var id int64
		var got string
		err = c.QueryRow(ctx, "register", label, uint(1)).Scan(&id, &got)
		must(t, err)
		if id != 1 || got != label {
			t.Fatalf("upsert returned %v %q", id, got)
		}
	}
	var label string
	must(t, c.QueryRow(ctx, "SELECT\n -- persisted value\n label FROM registration WHERE id = $1", int64(1)).Scan(&label))
	if label != "second" {
		t.Fatalf("stored label %q", label)
	}

}

func TestStaleInstances(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c, err := pgx.Connect(ctx, dsn(t))
	must(t, err)
	defer c.Close(ctx)
	_, err = c.Exec(ctx, "CREATE TABLE instance_sweep (id INTEGER PRIMARY KEY, last_seen TIMESTAMPTZ)")
	must(t, err)
	tx, err := c.Begin(ctx)
	must(t, err)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "INSERT INTO instance_sweep (id,last_seen) VALUES (1,$1),(2,CURRENT_TIMESTAMP),(3,NULL)", time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC))
	must(t, err)
	const q = "SELECT id FROM instance_sweep WHERE last_seen < (now() - make_interval(secs => $1)) ORDER BY id"
	for _, tc := range []struct {
		secs float64
		want int
	}{{1.25, 1}, {0, 1}, {-1, 2}} {
		rows, err := tx.Query(ctx, q, tc.secs)
		must(t, err)
		n := 0
		for rows.Next() {
			var id int32
			must(t, rows.Scan(&id))
			n++
			if int(id) != n {
				t.Fatalf("unexpected stale ID %d", id)
			}
		}
		must(t, rows.Err())
		rows.Close()
		if n != tc.want {
			t.Fatalf("sweep(%v) returned %d rows, want %d", tc.secs, n, tc.want)
		}
	}
}

func TestDeleteOrphanedConnections(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := pgx.Connect(ctx, dsn(t))
	must(t, err)
	defer c.Close(ctx)
	for _, sql := range []string{
		"CREATE TABLE peer_connections (id INTEGER PRIMARY KEY, account_id TEXT, peer_id TEXT)",
		"CREATE TABLE peers (id TEXT, account_id TEXT)",
		"INSERT INTO peers (id,account_id) VALUES ('live','a'),('other','b'),(NULL,'a')",
		"INSERT INTO peer_connections (id,account_id,peer_id) VALUES (1,'a','live'),(2,'a','other'),(3,'a',NULL),(4,'b','missing')",
	} {
		_, err = c.Exec(ctx, sql)
		must(t, err)
	}
	const cleanup = "DELETE FROM peer_connections WHERE account_id = $1 AND NOT EXISTS (SELECT 1 FROM peers WHERE peers.id = peer_connections.peer_id AND peers.account_id = peer_connections.account_id)"
	check := func(want []int32) {
		rows, err := c.Query(ctx, "SELECT id FROM peer_connections ORDER BY id")
		must(t, err)
		got, err := pgx.CollectRows(rows, pgx.RowTo[int32])
		must(t, err)
		if !slices.Equal(got, want) {
			t.Fatalf("remaining ids %v, want %v", got, want)
		}
	}
	tx, err := c.Begin(ctx)
	must(t, err)
	// An uncommitted parent on another session must not protect a child.
	other, err := pgx.Connect(ctx, dsn(t))
	must(t, err)
	defer other.Close(ctx)
	concurrent, err := other.Begin(ctx)
	must(t, err)
	_, err = concurrent.Exec(ctx, "INSERT INTO peers (id,account_id) VALUES ('other','a')")
	must(t, err)
	tag, err := tx.Exec(ctx, cleanup, "a")
	must(t, err)
	if tag.RowsAffected() != 2 {
		t.Fatalf("deleted %d, want 2", tag.RowsAffected())
	}
	must(t, tx.Rollback(ctx))
	check([]int32{1, 2, 3, 4})
	must(t, concurrent.Rollback(ctx))
	_, err = c.Exec(ctx, cleanup, "a")
	must(t, err)
	check([]int32{1, 4})
}

func TestQualifiedProjection(t *testing.T) {
	ctx := context.Background()
	c, err := pgx.Connect(ctx, dsn(t))
	must(t, err)
	defer c.Close(ctx)
	_, err = c.Exec(ctx, "CREATE TABLE account_settings (id TEXT PRIMARY KEY, settings_enabled BOOLEAN, settings_domain TEXT)")
	must(t, err)
	_, err = c.Exec(ctx, "INSERT INTO account_settings (id,settings_enabled,settings_domain) VALUES ('a',true,'example.test')")
	must(t, err)
	rows, err := c.Query(ctx, "SELECT account_settings.settings_enabled,account_settings.settings_domain FROM account_settings WHERE id = $1 LIMIT $2", "a", 1)
	must(t, err)
	defer rows.Close()
	if !rows.Next() {
		t.Fatalf("missing row: %v", rows.Err())
	}
	fields := rows.FieldDescriptions()
	values, err := rows.Values()
	must(t, err)
	if len(fields) != 2 || fields[0].Name != "settings_enabled" || fields[1].Name != "settings_domain" || values[0] != true || values[1] != "example.test" {
		t.Fatalf("qualified projection: fields=%v values=%v", fields, values)
	}
}

func TestLimitedDeleteSubquery(t *testing.T) {
	ctx := context.Background()
	c, err := pgx.Connect(ctx, dsn(t))
	must(t, err)
	defer c.Close(ctx)
	_, err = c.Exec(ctx, "CREATE TABLE access_log_entries (id INTEGER PRIMARY KEY, stamp INTEGER)")
	must(t, err)
	_, err = c.Exec(ctx, "INSERT INTO access_log_entries (id,stamp) VALUES (1,21),(2,12),(3,8)")
	must(t, err)
	tag, err := c.Exec(ctx, "DELETE FROM access_log_entries WHERE id IN (SELECT id FROM access_log_entries WHERE stamp < $1 ORDER BY stamp LIMIT $2)", 20, 1)
	must(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatalf("deleted %d, want 1", tag.RowsAffected())
	}
	rows, err := c.Query(ctx, "SELECT id FROM access_log_entries ORDER BY id")
	must(t, err)
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int32])
	must(t, err)
	if !slices.Equal(ids, []int32{1, 2}) {
		t.Fatalf("remaining ids %v", ids)
	}
}

func TestDistinctAccountsWithoutParent(t *testing.T) {
	ctx := context.Background()
	c, err := pgx.Connect(ctx, dsn(t))
	must(t, err)
	defer c.Close(ctx)
	for _, sql := range []string{
		"CREATE TABLE audit_accounts (id TEXT PRIMARY KEY)",
		"CREATE TABLE audit_events (account_id TEXT)",
		"INSERT INTO audit_accounts (id) VALUES ('kept')",
		"INSERT INTO audit_events (account_id) VALUES ('kept'),('orphan'),('orphan')",
	} {
		_, err = c.Exec(ctx, sql)
		must(t, err)
	}
	const query = "SELECT DISTINCT account_id FROM audit_events e WHERE NOT EXISTS (SELECT 1 FROM audit_accounts a WHERE a.id = e.account_id)"
	read := func(want []string) {
		rows, err := c.Query(ctx, query)
		must(t, err)
		got, err := pgx.CollectRows(rows, pgx.RowTo[string])
		must(t, err)
		if !slices.Equal(got, want) {
			t.Fatalf("orphan accounts %v, want %v", got, want)
		}
	}
	read([]string{"orphan"})
	_, err = c.Exec(ctx, "INSERT INTO audit_accounts (id) VALUES ('orphan')")
	must(t, err)
	read(nil)
}

func TestGroupByNameJoin(t *testing.T) {
	ctx := context.Background()
	c, err := pgx.Connect(ctx, dsn(t))
	must(t, err)
	defer c.Close(ctx)
	for _, sql := range []string{
		"CREATE TABLE lookup_groups (id TEXT PRIMARY KEY, account_id TEXT, name TEXT)",
		"CREATE TABLE lookup_peers (group_id TEXT, peer_id TEXT)",
		"INSERT INTO lookup_groups (id,account_id,name) VALUES ('a','org','same'),('b','org','same'),('c','other','same')",
		"INSERT INTO lookup_peers (group_id,peer_id) VALUES ('b','1'),('b','2')",
	} {
		_, err = c.Exec(ctx, sql)
		must(t, err)
	}
	const q = "SELECT lookup_groups.id,lookup_groups.name FROM lookup_groups LEFT JOIN lookup_peers ON lookup_peers.group_id = lookup_groups.id WHERE lookup_groups.account_id = $1 AND lookup_groups.name = $2 GROUP BY lookup_groups.id ORDER BY COUNT(lookup_peers.peer_id) DESC,lookup_groups.id LIMIT "
	for _, tc := range []struct {
		suffix string
		args   []any
		want   string
	}{
		{"1", []any{"org", "same"}, "b"},
		{"$3 OFFSET $4", []any{"org", "same", 1, 1}, "a"},
	} {
		var id, name string
		must(t, c.QueryRow(ctx, q+tc.suffix, tc.args...).Scan(&id, &name))
		if id != tc.want || name != "same" {
			t.Fatalf("got group %q %q, want %q", id, name, tc.want)
		}
	}
	_, err = c.Exec(ctx, "CREATE TABLE scoped_groups (id TEXT, account_id TEXT, name TEXT, PRIMARY KEY (account_id,id))")
	must(t, err)
	_, err = c.Exec(ctx, "SELECT scoped_groups.name FROM scoped_groups LEFT JOIN lookup_peers ON lookup_peers.group_id = scoped_groups.id GROUP BY scoped_groups.id")
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "42803" {
		t.Fatalf("partial primary key grouping: %v", err)
	}

}

func TestQualifiedJoinResultLabels(t *testing.T) {
	ctx := context.Background()
	c, err := pgx.Connect(ctx, dsn(t))
	must(t, err)
	defer c.Close(ctx)
	for _, sql := range []string{
		"CREATE TABLE label_parents (id TEXT PRIMARY KEY)",
		"CREATE TABLE label_children (id TEXT, parent TEXT)",
		"INSERT INTO label_parents (id) VALUES ('p')",
		"INSERT INTO label_children (id,parent) VALUES ('c','p')",
	} {
		_, err = c.Exec(ctx, sql)
		must(t, err)
	}
	rows, err := c.Query(ctx, `SELECT p.id,c.id,p.id AS "kept_label" FROM label_parents p JOIN label_children c ON c.parent = p.id`)
	must(t, err)
	defer rows.Close()
	if !rows.Next() {
		t.Fatalf("missing joined row: %v", rows.Err())
	}
	fields := rows.FieldDescriptions()
	values, err := rows.Values()
	must(t, err)
	if len(fields) != 3 || fields[0].Name != "id" || fields[1].Name != "id" || fields[2].Name != "kept_label" || values[0] != "p" || values[1] != "c" || values[2] != "p" {
		t.Fatalf("join fields=%v values=%v", fields, values)
	}
}

func TestParameterizedMembership(t *testing.T) {
	ctx := context.Background()
	c, err := pgx.Connect(ctx, dsn(t))
	must(t, err)
	defer c.Close(ctx)
	_, err = c.Exec(ctx, "CREATE TABLE memberships (id INTEGER PRIMARY KEY, account_id TEXT)")
	must(t, err)
	_, err = c.Exec(ctx, "INSERT INTO memberships (id,account_id) VALUES (1,'a'),(2,'a'),(3,'b')")
	must(t, err)
	const lookup = "SELECT id FROM memberships WHERE memberships.id IN ($1,$2) ORDER BY id"
	d, err := c.Prepare(ctx, "members", lookup)
	must(t, err)
	if !slices.Equal(d.ParamOIDs, []uint32{23, 23}) {
		t.Fatalf("IN parameter types %v", d.ParamOIDs)
	}
	rows, err := c.Query(ctx, "members", 2, 3)
	must(t, err)
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int32])
	must(t, err)
	if !slices.Equal(ids, []int32{2, 3}) {
		t.Fatalf("membership ids %v", ids)
	}
	tag, err := c.Exec(ctx, "DELETE FROM memberships WHERE id NOT IN ($1,$2)", 1, nil)
	must(t, err)
	if tag.RowsAffected() != 0 {
		t.Fatalf("NOT IN with NULL deleted %d", tag.RowsAffected())
	}
	tag, err = c.Exec(ctx, "DELETE FROM memberships WHERE account_id=$1 AND id IN ($2)", "a", 2)
	must(t, err)
	if tag.RowsAffected() != 1 {
		t.Fatalf("scoped membership deleted %d", tag.RowsAffected())
	}
}

func TestEmptyWildcardSchema(t *testing.T) {
	ctx := context.Background()
	c, err := pgx.Connect(ctx, dsn(t))
	must(t, err)
	defer c.Close(ctx)
	_, err = c.Exec(ctx, "CREATE TABLE empty_describe (last_name TEXT, id BIGINT, enabled BOOLEAN)")
	must(t, err)
	for _, args := range [][]any{nil, {pgx.QueryExecModeSimpleProtocol}} {
		rows, err := c.Query(ctx, "SELECT * FROM empty_describe LIMIT 1", args...)
		must(t, err)
		fields := rows.FieldDescriptions()
		if len(fields) != 3 || fields[0].Name != "last_name" || fields[0].DataTypeOID != 25 || fields[1].Name != "id" || fields[1].DataTypeOID != 20 || fields[2].Name != "enabled" || fields[2].DataTypeOID != 16 {
			t.Fatalf("empty wildcard description %v", fields)
		}
		if rows.Next() {
			t.Fatal("unexpected row")
		}
		must(t, rows.Err())
		rows.Close()
	}
}

func TestMigrationCatalogExistence(t *testing.T) {
	ctx := context.Background()
	c, err := pgx.Connect(ctx, dsn(t))
	must(t, err)
	defer c.Close(ctx)
	for _, sql := range []string{
		"CREATE TABLE meta_parent (id TEXT PRIMARY KEY)",
		"CREATE TABLE meta_child (id TEXT PRIMARY KEY, parent_id TEXT, CONSTRAINT meta_fk FOREIGN KEY (parent_id) REFERENCES meta_parent(id))",
		"CREATE INDEX meta_lookup ON meta_child (parent_id)",
	} {
		_, err = c.Exec(ctx, sql)
		must(t, err)
	}
	for _, tc := range []struct{ sql, name string }{
		{"SELECT count(*) FROM INFORMATION_SCHEMA.table_constraints WHERE table_schema = CURRENT_SCHEMA() AND table_name = $1 AND constraint_name = $2", "meta_fk"},
		{"SELECT count(*) FROM pg_indexes WHERE tablename = $1 AND indexname = $2 AND schemaname = CURRENT_SCHEMA()", "meta_lookup"},
	} {
		for _, check := range []struct {
			table, name string
			want        int
		}{
			{"meta_child", tc.name, 1}, {"meta_parent", tc.name, 0}, {"meta_child", "absent", 0},
		} {
			var count int
			must(t, c.QueryRow(ctx, tc.sql, check.table, check.name).Scan(&count))
			if count != check.want {
				t.Fatalf("%s.%s: got %d, want %d", check.table, check.name, count, check.want)
			}
		}
	}
}

type MigrationTypes struct {
	ID      string  `gorm:"primaryKey"`
	Token   string  `gorm:"type:varchar(255);unique"`
	Payload string  `gorm:"type:json"`
	Cost    float64 `gorm:"type:decimal(12,3)"`
}

func TestMigrationDeclaredTypes(t *testing.T) {
	db, err := gorm.Open(postgres.Open(dsn(t)), &gorm.Config{})
	must(t, err)
	raw, err := db.DB()
	must(t, err)
	defer raw.Close()
	must(t, db.AutoMigrate(&MigrationTypes{}))
	cols, err := db.Migrator().ColumnTypes(&MigrationTypes{})
	must(t, err)
	for _, col := range cols {
		switch col.Name() {
		case "token":
			length, ok := col.Length()
			unique, _ := col.Unique()
			if !ok || length != 255 || col.DatabaseTypeName() != "varchar" || !unique {
				t.Fatalf("token type=%s length=%d unique=%v", col.DatabaseTypeName(), length, unique)
			}
		case "payload":
			if col.DatabaseTypeName() != "json" {
				t.Fatalf("payload type=%s", col.DatabaseTypeName())
			}
		case "cost":
			prec, scale, ok := col.DecimalSize()
			if col.DatabaseTypeName() != "numeric" || !ok || prec != 12 || scale != 3 {
				t.Fatalf("cost type=%s precision=%d scale=%d", col.DatabaseTypeName(), prec, scale)
			}
		}
	}
	if len(cols) != 4 {
		t.Fatalf("introspected %d columns", len(cols))
	}
	must(t, db.AutoMigrate(&MigrationTypes{}))
}

func TestQualifiedWildcardAcrossLeftJoins(t *testing.T) {
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, dsn(t))
	must(t, err)
	defer conn.Close(ctx)
	for _, sql := range []string{
		"CREATE TABLE wildcard_peers (id TEXT PRIMARY KEY, lookup TEXT)",
		"CREATE TABLE wildcard_connections (peer_id TEXT PRIMARY KEY, instance_id TEXT, session_started_at BIGINT)",
		"CREATE TABLE wildcard_instances (id TEXT PRIMARY KEY, last_heartbeat BIGINT)",
		"INSERT INTO wildcard_peers (id,lookup) VALUES ('p1','key1'),('p2','key2')",
		"INSERT INTO wildcard_connections (peer_id,instance_id,session_started_at) VALUES ('p1','i1',42)",
		"INSERT INTO wildcard_instances (id,last_heartbeat) VALUES ('i1',7)",
	} {
		_, err = conn.Exec(ctx, sql)
		must(t, err)
	}
	const queryTemplate = `SELECT p.*, pc.session_started_at AS conn_started, mi.last_heartbeat AS instance_sequence
        FROM wildcard_peers p LEFT JOIN wildcard_connections pc ON %s
        LEFT JOIN wildcard_instances mi ON %s WHERE p.lookup = $1 LIMIT $2`
	for _, first := range []string{"p.id = pc.peer_id", "pc.peer_id = p.id"} {
		for _, second := range []string{"pc.instance_id = mi.id", "mi.id = pc.instance_id"} {
			t.Run(first+" AND "+second, func(t *testing.T) {
				checkWildcardAcrossLeftJoins(t, conn, fmt.Sprintf(queryTemplate, first, second))
			})
		}
	}
}

func checkWildcardAcrossLeftJoins(t *testing.T, conn *pgx.Conn, query string) {
	t.Helper()
	ctx := context.Background()
	for _, tc := range []struct {
		key, id   string
		connected bool
	}{
		{"key1", "p1", true},
		{"key2", "p2", false},
	} {
		rows, err := conn.Query(ctx, query, tc.key, 1)
		must(t, err)
		fields := rows.FieldDescriptions()
		if len(fields) != 4 || fields[0].Name != "id" || fields[1].Name != "lookup" || fields[2].Name != "conn_started" || fields[3].Name != "instance_sequence" {
			t.Fatalf("unexpected wildcard fields: %v", fields)
		}
		if !rows.Next() {
			t.Fatalf("missing peer row: %v", rows.Err())
		}
		var gotID, gotLookup string
		var started, sequence *int64
		must(t, rows.Scan(&gotID, &gotLookup, &started, &sequence))
		rows.Close()
		must(t, rows.Err())
		if gotID != tc.id || gotLookup != tc.key {
			t.Fatalf("unexpected peer: %q %q", gotID, gotLookup)
		}
		if tc.connected {
			if started == nil || sequence == nil || *started != 42 || *sequence != 7 {
				t.Fatalf("unexpected connection data: %v %v", started, sequence)
			}
		} else if started != nil || sequence != nil {
			t.Fatalf("unexpected connection data for unconnected peer: %v %v", started, sequence)
		}
	}
}
