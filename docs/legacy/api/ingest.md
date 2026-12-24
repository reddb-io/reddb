# Ingest over HTTP

Send logs, events and other JSON rows without writing `INSERT` statements.

| What you send | Endpoint |
|---|---|
| Rows with columns, for tables and hypertables | `POST /collections/{name}/bulk/rows` |
| JSON documents | `POST /collections/{name}/bulk/documents` |
| Log lines that get their own time and ID | [`POST /logs/{name}/append`](../guides/log-collections.md) |
| Prometheus samples | [`POST /api/v1/write`](../operations/metrics-compatibility.md) |

If your server has a login, add `-H "Authorization: Bearer $TOKEN"` to every request.

> [!WARNING]
> In a cluster, create the table first and write only with SQL over `POST /query`.
> Other writes [can be lost](../reference/limitations.md#known-issues).

## Rows

```bash
curl -X POST http://127.0.0.1:5000/collections/access_log/bulk/rows \
  -H 'content-type: application/json' \
  -d '{
    "items": [
      {"fields": {"ts": 1714000000000000000, "service": "api", "status": 200, "latency_ms": 3}},
      {"fields": {"ts": 1714000000100000000, "service": "api", "status": 500, "latency_ms": 842}}
    ]
  }'
```

```json
{"ok": true, "count": 2}
```

## Documents

```bash
curl -X POST http://127.0.0.1:5000/collections/app_events/bulk/documents \
  -H 'content-type: application/json' \
  -d '{
    "items": [
      {"body": {"level": "info", "message": "started", "host": {"name": "web-1"}}},
      {"body": {"level": "error", "message": "disk full", "host": {"name": "web-2"}}}
    ]
  }'
```

The answer has the `count` and one entry in `items` for each document.

## If one item is wrong

The whole request is refused with `400` and nothing is stored. The message names the item,
counted from 0:

```json
{"ok": false, "error": "bulk item 1 failed: query error: row create payload must contain an object field named 'fields'"}
```

## Tips

- Send many rows in one request. A request for every row is much slower.
- For the highest speed from your own program, use the
  [binary bulk insert over gRPC](grpc.md#binary-bulk-insert).

## Large files

**Send at most 10,000 rows in one request, and run `POST /checkpoint` now and then and once at
the end.** Otherwise the server may stop saving in the background: memory, log and files grow,
and the start after a crash takes long. Do this while no other client updates data.

This loads a file with one JSON object on each line. It needs jq 1.7 or newer: older versions
round large numbers, such as times in nanoseconds.

```bash
split -l 10000 today.ndjson part-
for file in part-*; do
  jq -c -s '{items: map({fields: .})}' "$file" |
    curl --fail-with-body -X POST http://127.0.0.1:5000/collections/access_log/bulk/rows \
      -H 'content-type: application/json' --data-binary @-
done
curl -X POST http://127.0.0.1:5000/checkpoint
```

For more than about 100,000 rows, call `/checkpoint` inside the loop too.

## A CSV file

Create the table first. The first line of the file holds the names of the columns. The server
turns the values into the types of the table, and an empty value becomes `NULL`.

```python
import csv, itertools, json, urllib.request

URL = "http://127.0.0.1:5000"

def post(path, body):
    request = urllib.request.Request(
        URL + path, json.dumps(body).encode(), {"content-type": "application/json"})
    with urllib.request.urlopen(request) as answer:  # an error stops the script
        return json.load(answer)

with open("users.csv", encoding="utf-8", newline="") as file:
    rows = csv.DictReader(file)
    while part := list(itertools.islice(rows, 10_000)):
        items = [{"fields": {k: v or None for k, v in row.items()}} for row in part]
        post("/collections/users/bulk/rows", {"items": items})
        post("/checkpoint", {})
```

If it stops with an error, the parts before it are already stored. Give the table a primary
key: then a repeated part is refused instead of being stored twice.

A `JSON` column refuses text. For such a column, send `json.loads(v)` instead of `v`.

## See also

- [HTTP API](http.md)
- [Hypertables](../data-models/hypertables.md)
- [Using RedDB for logs](../guides/using-reddb-for-logs.md)
