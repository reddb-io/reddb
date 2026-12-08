package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

func TestNetBirdStorePredicates(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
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
	defer conn.Close(ctx)

	for _, sql := range []string{
		"DROP TABLE IF EXISTS netbird_predicate_groups",
		"CREATE TABLE netbird_predicate_groups (id TEXT PRIMARY KEY, account_id TEXT, resources TEXT)",
		`INSERT INTO netbird_predicate_groups VALUES ('fixture', 'account', '[{"id":"resource"}]'), ('other', 'account', NULL), ('other-account', 'unrelated', '[{"id":"resource"}]')`,
	} {
		if _, err := conn.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	defer conn.Exec(ctx, "DROP TABLE netbird_predicate_groups")

	likeQuery := "SELECT id FROM netbird_predicate_groups WHERE account_id = $1 AND resources LIKE $2"
	description, err := conn.Prepare(ctx, "", likeQuery)
	if err != nil {
		t.Fatal(err)
	}
	if len(description.ParamOIDs) != 2 || description.ParamOIDs[1] != pgtype.TextOID {
		t.Fatalf("unexpected parameter OIDs: %v", description.ParamOIDs)
	}
	var id string
	if err := conn.QueryRow(ctx, likeQuery, "account", `%"id":"resource"%`).Scan(&id); err != nil || id != "fixture" {
		t.Fatalf("LIKE result: %q, %v", id, err)
	}
	if err := conn.QueryRow(ctx, likeQuery, "account", nil).Scan(&id); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("a NULL LIKE pattern should select no rows, got %v", err)
	}

	other, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close(ctx)
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	const lookup = "SELECT * FROM netbird_predicate_groups WHERE account_id = $1 AND id = $2 LIMIT $3"
	var account, resources string
	err = tx.QueryRow(ctx, lookup+" FOR NO KEY UPDATE", "account", "fixture", int64(1)).Scan(&id, &account, &resources)
	if err != nil || id != "fixture" {
		t.Fatalf("locking lookup: %q, %v", id, err)
	}
	err = other.QueryRow(ctx, lookup+" FOR UPDATE NOWAIT", "account", "fixture", int64(1)).Scan(&id, &account, &resources)
	var lockError *pgconn.PgError
	if !errors.As(err, &lockError) || lockError.Code != "55P03" {
		t.Fatalf("a competing writer should conflict until rollback, got %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	err = other.QueryRow(ctx, lookup+" FOR UPDATE NOWAIT", "account", "fixture", int64(1)).Scan(&id, &account, &resources)
	if err != nil || id != "fixture" {
		t.Fatalf("lock should be released by rollback: %q, %v", id, err)
	}
}
