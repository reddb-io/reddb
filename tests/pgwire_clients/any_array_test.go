package main

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

func TestAnyArrayParameters(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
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
		"DROP TABLE IF EXISTS pgwire_any_items",
		"CREATE TABLE pgwire_any_items (id BIGINT, label TEXT)",
		"INSERT INTO pgwire_any_items VALUES (9007199254740992, 'alice'), (9007199254740993, 'bob'), (3, NULL), (4, 'a,b')",
	} {
		if _, err := conn.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	defer conn.Exec(ctx, "DROP TABLE pgwire_any_items")

	read := func(sql string, argument any) []string {
		t.Helper()
		rows, err := conn.Query(ctx, sql, argument)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		values, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return values
	}

	textQuery := "SELECT label FROM pgwire_any_items WHERE label = ANY($1) ORDER BY label"
	for _, entry := range []struct {
		sql string
		oid uint32
	}{
		{textQuery, pgtype.TextArrayOID},
		{"SELECT label FROM pgwire_any_items WHERE id = ANY($1)", pgtype.Int8ArrayOID},
		{"SELECT label FROM pgwire_any_items WHERE id = SOME($1)", pgtype.Int8ArrayOID},
	} {
		description, err := conn.Prepare(ctx, "", entry.sql)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(description.ParamOIDs, []uint32{entry.oid}) {
			t.Fatalf("%s parameter types: %v", entry.sql, description.ParamOIDs)
		}
	}

	matches := read(textQuery, []string{"bob", "a,b", "bob", "missing"})
	if !reflect.DeepEqual(matches, []string{"a,b", "bob"}) {
		t.Fatalf("text array rows: %v", matches)
	}
	if values := read(textQuery, []string{}); len(values) != 0 {
		t.Fatalf("empty array returned rows: %v", values)
	}
	if values := read(textQuery, []string(nil)); len(values) != 0 {
		t.Fatalf("NULL array returned rows: %v", values)
	}
	if values := read("SELECT label FROM pgwire_any_items WHERE id = ANY($1)", []int64{9007199254740993}); !reflect.DeepEqual(values, []string{"bob"}) {
		t.Fatalf("large bigint array rows: %v", values)
	}
	if values := read("SELECT label FROM pgwire_any_items WHERE id = SOME($1)", []int64{9007199254740993}); !reflect.DeepEqual(values, []string{"bob"}) {
		t.Fatalf("large bigint array rows with SOME: %v", values)
	}
	if values := read("SELECT label FROM pgwire_any_items WHERE NOT (label = ANY($1))", []*string{nil}); len(values) != 0 {
		t.Fatalf("NOT over a NULL comparison returned rows: %v", values)
	}
	var matched pgtype.Bool
	err = conn.QueryRow(ctx,
		"SELECT label = ANY($1::text[]) AS matched FROM pgwire_any_items WHERE id = 3",
		[]string{"alice"}).Scan(&matched)
	if err != nil || matched.Valid {
		t.Fatalf("NULL operand should yield NULL, got %+v (%v)", matched, err)
	}
}
