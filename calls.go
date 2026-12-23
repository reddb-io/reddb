// The insert calls of the Go client of v1.62.24.
package main

import (
	"context"
	"fmt"
	"os"
	"strings"

	reddb "github.com/reddb-io/reddb-go"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	ctx := context.Background()
	for _, uri := range os.Args[1:] {
		db, err := reddb.Connect(ctx, uri)
		check(err)
		t := "go_" + strings.Split(uri, ":")[0]
		check(db.Insert(ctx, t, map[string]any{"id": 1, "v": "x", "wide": 1e20}))
		many, err := db.BulkInsert(ctx, t, []any{map[string]any{"id": 2, "v": "x"}, map[string]any{"id": 3, "v": "x"}})
		check(err)
		rows, err := db.Query(ctx, "SELECT COUNT(*) AS n3 FROM "+t+" WHERE v = 'x'")
		check(err)
		wide, err := db.Query(ctx, "SELECT v FROM "+t+" WHERE wide > 1e19")
		check(err)
		fmt.Printf("Go %s %+v %s %s\n", uri, many, rows, wide)
		if !strings.Contains(string(rows), `"n3":3`) || !strings.Contains(string(wide), `"v":"x"`) {
			panic("wrong rows")
		}
	}
}
