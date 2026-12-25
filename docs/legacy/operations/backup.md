# Back up and restore

**Stop the server and copy its whole data folder.** This works for every kind
of database, with and without a vault. An online backup only works for some
setups, and a restore to a chosen time doesn't work yet. Both are explained
below.

> [!WARNING]
> Never copy only the `.rdb` file. The newest rows can be in the files next to
> it. A copy without them can open normally and have fewer rows, without an
> error.

> [!WARNING]
> **Do you make online backups with `RED_BACKEND=fs` or `nfs`? Your older backups can be
> in the wrong folder.** With a path like `RED_FS_PATH=/mnt/backups/reddb`, only the newest
> backup arrives there. All the others are in the folder where the server was started, often
> on the same disk as the database. The answer still says `"uploaded": true`.
> With our Docker image, the wrong folder is on the data volume.
> [Check your online backups](#check-where-your-online-backups-are) now.

> [!WARNING]
> **`RED_BACKUP_INTERVAL_SECS` has no effect.** If you relied on it, you have no regular
> backups. Check the date of your newest `.snapshot` file, and
> [turn on regular online backups](#make-online-backups-regularly) or copy the stopped server
> regularly.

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
runs. It needs a remote store and a database in a single file. Make it while no updates are running.
If you can't pause them, use a [stopped copy](#make-a-backup).

| Setup | Online backup |
|---|---|
| Single file (`--storage-preset embedded`), without a vault | Works |
| Any database with a vault | Refused |
| The `serverless`, `primary-replica-*` and `cluster` presets | Refused |

This example uses a folder on another disk or machine as the remote store:

```bash
export RED_BACKEND=fs
export RED_FS_PATH=/mnt/backups/reddb
export REDDB_LOCAL_BACKEND_ROOT=/
red server --path /var/lib/reddb/data.rdb --storage-preset embedded \
  --http --http-bind 127.0.0.1:5000
curl -X POST http://127.0.0.1:5000/admin/backup
```

**Check that the answer has `"uploaded": true`.** Without a remote store the
answer is `"ok": true` with `"uploaded": false`, and no copy has left the
server. From v1.62.24, the request fails if the store in `RED_BACKEND` can't be
used. Earlier versions also answered `"ok": true` then.

**On Linux and macOS, always set `REDDB_LOCAL_BACKEND_ROOT=/` with an absolute
`RED_FS_PATH`.** Without it, the backups go to the wrong folder. On Windows, a path with a
drive letter, such as `D:\backups`, goes to the right folder. Don't set the variable to `/`
there: the server then doesn't start. After the first backup, look for a file that ends in
`.snapshot`:

```bash
ls /mnt/backups/reddb/clusters/dev/snapshots
```

With the unit of `scripts/install-systemd-service.sh`, the server can only write to its data
folder. Run `sudo systemctl edit reddb`, add these lines, and restart the server. Without
`ReadWritePaths`, the backup fails with `Read-only file system`:

```ini
[Service]
ReadWritePaths=/mnt/backups/reddb
Environment=RED_BACKEND=fs
Environment=RED_FS_PATH=/mnt/backups/reddb
Environment=REDDB_LOCAL_BACKEND_ROOT=/
```

The refused setups answer with status 500 and `online backup of paged or
operational-directory stores requires a checkpoint-consistent physical bundle`.
Use a stopped copy there.

**The official builds don't include S3.** `RED_BACKEND=s3` needs your own build
with the Cargo feature `backend-s3`. The official builds support `fs`, `nfs` and
`http`.

### Check where your online backups are

This concerns every server with `RED_BACKEND=fs` or `nfs` and an absolute `RED_FS_PATH`, if
`REDDB_LOCAL_BACKEND_ROOT` isn't set. In this example, `RED_FS_PATH` is
`/mnt/backups/reddb`, and the server was started in `/var/lib/reddb`.

1. **Look for the snapshots:** `ls /mnt/backups/reddb/clusters/dev/snapshots`. If the folder
   is missing or the last backup isn't in it, your server is affected. A file `data.rdb` in
   `/mnt/backups/reddb/clusters/dev` doesn't prove the opposite: it is a copy of the newest
   backup only, and each backup replaces it.
2. **Find the other backups.** They are in the start folder, followed by the whole path of
   `RED_FS_PATH`: `/var/lib/reddb/mnt/backups/reddb`. With our Docker image, that is
   `/data` and the path, for example `/data/backups`. With our systemd unit, the start folder
   is the data folder. If you don't know it, search for the files:
   `find / -name '*.snapshot' 2>/dev/null`.
3. **Copy them to a safe place,** on another disk or machine, before you change anything:

   ```bash
   cp -a /var/lib/reddb/mnt/backups/reddb /safe/place/reddb-online-backups
   ```

4. Stop the server. Copy the same files to the right folder, so that you can list and restore
   them together with the new ones:

   ```bash
   cp -a /var/lib/reddb/mnt/backups/reddb/. /mnt/backups/reddb/
   ```

5. Set `REDDB_LOCAL_BACKEND_ROOT=/` and start the server.
6. Make a backup, and check that a new file is in
   `/mnt/backups/reddb/clusters/dev/snapshots`. Delete the files in the start folder only
   after that.

### Make online backups regularly

The server can repeat the online backup by itself, but only in a setup where an online backup
works. **First make one with `POST /admin/backup` and check where it is.** Then turn on one
backup a day (86400 seconds):

```bash
curl -X PUT http://127.0.0.1:5000/config/backup.enabled -d '{"value": true}'
curl -X PUT http://127.0.0.1:5000/config/backup.interval_secs -d '{"value": 86400}'
```

**Restart the server after that.** The settings have no effect before. Then
`curl http://127.0.0.1:5000/backup/status` must show `"running":true` and
`"interval_secs":86400`.

- **The first backup is made one whole interval after the start.** Each restart begins the
  wait again. A server that restarts every night never makes a daily backup this way: call
  `POST /admin/backup` from your own job instead.
- **Choose a time without updates.** The interval counts from the start of the server. If that
  isn't exact enough, pause the updates and call `POST /admin/backup` from your own job.
- **Watch `total_failures` in `/backup/status`.** A failed backup is counted there, and the
  server tries again only after the next interval.
- **The server never removes old backups, and each one is a full copy.** They fill the disk if
  you don't delete them. Use your own daily job. This one keeps the newest 14:

  ```bash
  cd /mnt/backups/reddb/clusters/dev/snapshots &&
    ls -t *.snapshot | tail -n +15 |
    while read -r f; do rm -- "$f" "$f.manifest.json"; done
  ```

The environment variable `RED_BACKUP_INTERVAL_SECS` has no effect.
`SET CONFIG backup.interval_secs` doesn't change the interval either: use `PUT /config`.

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
can also fetch the newest state itself when it starts with
`RED_AUTO_RESTORE=true` and the same store settings.

A server also uploads its whole database, as `data.rdb`, with every checkpoint and when it
stops. From v1.62.27 on, a server with an empty data folder takes that file if it is newer than
the newest online backup. Before, it took the online backup, and rows written after it were
missing without an error.

If the two come from different databases, nobody can say which one is newer, and the server doesn't
start. This can also happen after a promotion or after `red compact`, until the next online backup.
Choose one for the next start:

- **The file of the last checkpoint:** `RED_AUTO_RESTORE=false`.
- **The newest online backup:** `RED_RESTORE_TO_TIMESTAMP=9999999999999`.

Remove the setting after the start, and make a new online backup.

### Which moments you can go back to

Everything written after the newest online backup or checkpoint is lost with the server's disk.

A single server can only go back to the moment of a backup. If you ask for a time
between two backups, you get the earlier one.

A primary also stores its replication log with every backup. From v1.62.27 on, it can go
back to any moment between its first and its newest backup, with `--target-time` in
milliseconds since 1970. It has to be a primary that can make an online backup, so one with
the `embedded` preset and without a vault.

Backups of older versions can't do this. They stored the log in another place: a `wal`
folder where the server was started, or `wal/` at the top of the bucket.

### If a part of the backup is missing

From v1.62.27 on, a restore stops with an error if the newest backup or the end of the
replication log is missing. Before, it restored older data and reported success.

1. Look for the missing files first. The error names what is missing.
2. To restore what is left, add `--allow-incomplete` to `red pitr-restore`. A server that
   restores itself at the start needs `RED_RESTORE_INCOMPLETE=true` instead. The answer or the
   log then has a warning. Remove the setting after the start.

A restore can also succeed with the warning `nobody can say whether this restore is complete`.
That happens when the description of the newest backup, `manifests/head.json`, isn't there, or
when a single server has no backup of the chosen time. Compare the newest rows with what you
expect.

A server that restores itself at the start now also stops if a backup is there but can't be
restored. Before, it could start with less data, or with an empty database.

The [archive for serverless databases](../deployment/serverless.md) is separate.
It brings a database back to its latest state, not to a chosen time.

## `red dump` is not a backup

It exports rows only, without table definitions, indexes, users, secrets, `TTL` and
`RETENTION`. See
[CLI logical JSON export](https://github.com/reddb-io/reddb/blob/v1.62.24/docs/legacy/operations/cli-logical-export.md).
