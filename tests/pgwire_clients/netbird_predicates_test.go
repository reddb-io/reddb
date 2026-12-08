package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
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

	t.Run("policy rules by resource", func(t *testing.T) {
		for _, sql := range []string{
			"CREATE TABLE policies (id TEXT PRIMARY KEY, account_id TEXT)",
			"CREATE TABLE policy_rules (id TEXT PRIMARY KEY, policy_id TEXT, source_resource TEXT, destination_resource TEXT)",
			"INSERT INTO policies VALUES ('local', 'account'), ('remote', 'unrelated')",
			`INSERT INTO policy_rules VALUES ('dest', 'local', NULL, '{"ID":"peer"}'),
				('source', 'local', '{"ID":"peer"}', NULL), ('remote-peer', 'remote', '{"ID":"peer"}', NULL),
				('different', 'local', '{"ID":"other"}', NULL), ('empty', 'local', NULL, NULL)`,
		} {
			if _, err := conn.Exec(ctx, sql); err != nil {
				t.Fatal(err)
			}
		}
		defer conn.Exec(ctx, "DROP TABLE policies")
		defer conn.Exec(ctx, "DROP TABLE policy_rules")
		const lookup = `SELECT * FROM "policy_rules" WHERE policy_id IN (SELECT "id" FROM "policies" WHERE account_id = $1) AND ((source_resource LIKE $2 OR destination_resource LIKE $3))`
		description, err := conn.Prepare(ctx, "", lookup)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(description.ParamOIDs, []uint32{pgtype.TextOID, pgtype.TextOID, pgtype.TextOID}) {
			t.Fatalf("expected three text parameters, got %v", description.ParamOIDs)
		}
		for _, account := range []struct {
			id  string
			ids []string
		}{
			{"account", []string{"dest", "source"}},
			{"unrelated", []string{"remote-peer"}},
		} {
			rows, err := conn.Query(ctx, lookup, account.id, `%"ID":"peer"%`, `%"ID":"peer"%`)
			if err != nil {
				t.Fatal(err)
			}
			ids, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (string, error) {
				// NetBird maps columns by name. Keep the exact wildcard query
				// while allowing the system columns RedDB includes in its rows.
				fields, err := pgx.RowToMap(row)
				if err != nil {
					return "", err
				}
				id, ok := fields["id"].(string)
				if !ok {
					return "", fmt.Errorf("expected a text policy rule ID, got %T", fields["id"])
				}
				return id, nil
			})
			if err != nil {
				t.Fatal(err)
			}
			slices.Sort(ids)
			if !slices.Equal(ids, account.ids) {
				t.Fatalf("account %q expected policy rules %v, got %v", account.id, account.ids, ids)
			}
		}
	})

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
