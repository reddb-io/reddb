# Back up and restore

**Stop the server and copy its whole data folder.** This works for every kind
of database, with and without a vault. An online backup only works for some
setups, and a restore to a chosen time doesn't work yet. Both are explained
below.

> [!WARNING]
> Never copy only the `.rdb` file. The newest rows can be in the files next to
> it. A copy without them can open normally and have fewer rows, without an
> error.

## Make a backup

### With systemd or a plain binary

```bash
sudo systemctl stop reddb
sudo cp -a /var/lib/reddb /backups/reddb-2026-12-22
sudo systemctl start reddb
```

Copy the folder that holds the database file, with everything in it.

**Don't start a replica from this copy.** Rows that were deleted can come back on it,
without an error. See
[Before you start a new replica](../deployment/replication.md#before-you-start-a-new-replica).

### With Docker

The container name is the one in `examples/docker-compose.vault.yml`:

```bash
docker stop -t 60 reddb-vault
docker run --rm --volumes-from reddb-vault:ro -v "$PWD:/backup" alpine \
  tar -C /data -czf /backup/reddb-2026-12-22.tar.gz .
docker start reddb-vault
```

### Keep the certificate too

A database with a vault only opens with its certificate, which isn't in the
data folder. Store the certificate separately. See
[Backup the cert offline](../security/vault.md#backup-the-cert-offline).

## Check the backup

A backup counts only after you have opened it. Start a server on a second copy,
because the server changes the files it opens, and compare a row count with the
original.

```bash
cp -a /backups/reddb-2026-12-22 /tmp/reddb-check
red server --path /tmp/reddb-check/data.rdb --http --http-bind 127.0.0.1:5999
```

With a vault, also set `REDDB_CERTIFICATE_FILE` to the certificate of the
original. With Docker, unpack the backup into a new volume:

```bash
docker volume create reddb-check
docker run --rm -v reddb-check:/data -v "$PWD:/backup:ro" alpine \
  tar -C /data -xzf /backup/reddb-2026-12-22.tar.gz
docker run -d --name reddb-check \
  --user "$(docker inspect -f '{{.Config.User}}' reddb-vault)" \
  -p 127.0.0.1:5999:5000 -v reddb-check:/data \
  -e REDDB_CERTIFICATE="$(cat reddb_certificate.txt)" \
  ghcr.io/reddb-io/reddb:latest
```

Then log in and count the rows of a table:

```bash
TOKEN=$(curl -s -X POST http://127.0.0.1:5999/auth/login \
  -H 'Content-Type: application/json' \
  -d '{"username": "admin", "password": "..."}' | jq -r .token)
curl -s -X POST http://127.0.0.1:5999/query \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"query": "SELECT COUNT(*) FROM customers"}'
```

## Restore a backup

1. Stop the server.
2. Move its data folder away. Don't delete it yet.
3. Copy the backup to the same place, with the same owner.
4. Start the server with the same certificate, and count the rows again.

## Online backup

`POST /admin/backup` copies the database to a remote store while the server
runs. It needs a remote store and a database in a single file.

| Setup | Online backup |
|---|---|
| Single file (`--storage-preset embedded`), without a vault | Works |
| Any database with a vault | Refused |
| The `serverless`, `primary-replica-*` and `cluster` presets | Refused |

This example uses a folder on another disk or machine as the remote store:

```bash
export RED_BACKEND=fs
export RED_FS_PATH=/mnt/backups/reddb
red server --path /var/lib/reddb/data.rdb --storage-preset embedded \
  --http --http-bind 127.0.0.1:5000
curl -X POST http://127.0.0.1:5000/admin/backup
```

**Check that the answer has `"uploaded": true`.** Without a remote store the
answer is `"ok": true` with `"uploaded": false`, and no copy has left the
server. From v1.62.24, the request fails if the store in `RED_BACKEND` can't be
used. Earlier versions also answered `"ok": true` then.

The refused setups answer with status 500 and `online backup of paged or
operational-directory stores requires a checkpoint-consistent physical bundle`.
Use a stopped copy there.

**The official builds don't include S3.** `RED_BACKEND=s3` needs your own build
with the Cargo feature `backend-s3`. The official builds support `fs`, `nfs` and
`http`.

### Restore an online backup

List the backups, and restore one into a new file:

```bash
red pitr-list --snapshot-prefix /mnt/backups/reddb/clusters/dev/snapshots \
  --wal-prefix /mnt/backups/reddb/clusters/dev/wal
red pitr-restore --snapshot-prefix /mnt/backups/reddb/clusters/dev/snapshots \
  --wal-prefix /mnt/backups/reddb/clusters/dev/wal \
  --target-time 0 --dest ./restored/data.rdb
```

`--target-time 0` takes the newest backup. A server with an empty data folder
can also fetch the newest backup itself when it starts with
`RED_AUTO_RESTORE=true` and the same store settings.

### You can only go back to the moment of a backup

Everything written after the newest backup is lost with the server's disk. If
you ask for a time between two backups, you get the earlier one, or an error on
a primary. Restoring to any moment is planned, but it doesn't work yet.

The [archive for serverless databases](../deployment/serverless.md) is separate.
It brings a database back to its latest state, not to a chosen time.

## `red dump` is not a backup

It exports rows only, without table definitions, indexes, users and secrets. See
[CLI logical JSON export](cli-logical-export.md).
