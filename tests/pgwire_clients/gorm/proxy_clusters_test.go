package store_test

import (
	"cmp"
	"slices"
	"testing"
	"time"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func TestProxyClusterAggregate(t *testing.T) {
	db, err := gorm.Open(postgres.Open(dsn(t)), &gorm.Config{})
	must(t, err)
	raw, err := db.DB()
	must(t, err)
	defer raw.Close()

	must(t, db.Exec("CREATE TABLE proxy_fixture (id TEXT PRIMARY KEY, cluster_address TEXT, account_id TEXT, status TEXT, last_seen TIMESTAMPTZ)").Error)
	defer db.Exec("DROP TABLE proxy_fixture")
	type cluster struct {
		ID               string
		Address          string
		ConnectedProxies int
		Online           bool
		AccountOwned     bool
	}
	cutoff := time.Date(2026, 12, 7, 14, 22, 13, 123000000, time.UTC)
	read := func(account string) []cluster {
		t.Helper()
		var rows []cluster
		must(t, db.Table("proxy_fixture").Select(
			"MIN(id) AS id, cluster_address AS address, "+
				"COUNT(CASE WHEN status = ? AND last_seen > ? THEN 1 END) AS connected_proxies, "+
				"MAX(CASE WHEN status = ? AND last_seen > ? THEN 1 ELSE 0 END) > 0 AS online, "+
				"MAX(CASE WHEN account_id IS NOT NULL THEN 1 ELSE 0 END) > 0 AS account_owned",
			"connected", cutoff, "connected", cutoff).
			Where("account_id IS NULL OR account_id = ?", account).
			Group("cluster_address").Scan(&rows).Error)
		slices.SortFunc(rows, func(a, b cluster) int {
			return cmp.Compare(a.Address, b.Address)
		})
		return rows
	}
	if rows := read("test-account"); len(rows) != 0 {
		t.Fatalf("empty store yielded %v", rows)
	}

	active := cutoff.Add(time.Millisecond)
	for _, row := range [][]any{
		{"a", "shared.test", nil, "connected", cutoff},
		{"b", "shared.test", nil, "connected", active},
		{"c", "owned.test", "test-account", "offline", active},
		{"d", "private.test", "other-account", "connected", active},
		{"e", "owned.test", "test-account", "connected", nil},
	} {
		must(t, db.Exec("INSERT INTO proxy_fixture VALUES (?, ?, ?, ?, ?)", row...).Error)
	}
	expected := []cluster{
		{ID: "c", Address: "owned.test", ConnectedProxies: 0, Online: false, AccountOwned: true},
		{ID: "a", Address: "shared.test", ConnectedProxies: 1, Online: true, AccountOwned: false},
	}
	if rows := read("test-account"); !slices.Equal(rows, expected) {
		t.Fatalf("clusters = %+v, want %+v", rows, expected)
	}
}
