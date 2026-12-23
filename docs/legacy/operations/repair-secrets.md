# Check and repair stored secrets

`red repair-secrets` checks how `SECRET()` and `PASSWORD()` values are stored in
a database file. If a value isn't in its protected form, the command can write a
repaired copy of the database. It never prints a value and never changes the
source.

The count in step 3 covers stored values only. **Write the copy even if no row is
affected, if one of these is true:**

- Your queries have passwords or secrets in their text, such as
  `VERIFY_PASSWORD(pw, 'typed password')` or `tok = 'typed secret'` on a `SECRET`
  column. Queries that send them as parameters don't need this.
- A version up to v1.28.25 ever used this folder, and you put secrets into a queue
  or into an `APPEND ONLY` table. These versions kept compressed copies of the
  messages and rows, also of messages that were removed later. No newer version
  reads or deletes these files, and the count doesn't include them. The new folder
  doesn't get them.

**Have you already upgraded without this repair?** Then these files are still in
your folder. The steps are the same: use the folder that the server uses now as
`--source`.

1. Replace every password and secret that anybody else could have read in the old
   files, a replica or a backup. A repair can't undo what somebody has already
   copied. Store the new values in this database only when step 5 is done.
2. Stop the server.
3. Count the affected rows. This changes nothing:

   ```sh
   red repair-secrets --source /data/data.rdb
   ```

4. If the server uses a vault, set `REDDB_CERTIFICATE` or
   `REDDB_VAULT_PASSPHRASE` as the server does. Then write the copy. The folder
   must not exist, and it needs about twice the space of the database while the
   command runs:

   ```sh
   red repair-secrets --source /data/data.rdb --destination-dir /data-new
   ```

   If this step stops with `invalid physical metadata JSON`, a much older
   version wrote the folder. Nothing was changed. Copy the whole folder and start
   this version once with the copy, with the same vault and login settings, and
   with `--http-bind 127.0.0.1:5000` as the only `bind` option, so that nobody
   else reaches it. Stop it, and repeat this step with the copy as `--source`. In
   step 7, delete this copy too.

5. Start the server with `/data-new/data.rdb` and check it. Until step 7, the
   old folder is your way back: the old version starts with it as before, but
   without anything that was written since step 2.

   **Is there no vault, did v1.26.7 use this database last, and do you want to
   require a login?** Then set `--require-auth`, `REDDB_USERNAME` and
   `REDDB_PASSWORD` at every start of this version, also at an extra start in
   step 4. After one start without them, this is no longer possible. Other
   accounts are lost at every restart, because only a vault keeps them.
6. Make a new backup: stop the server and copy the whole folder. Test the backup:
   start this version with a second copy of it, only on `127.0.0.1` and on a free
   port, and check the rows.
7. When everything works, delete the old folder, every copy of it, the old
   replicas and the old backups. The command can't repair them.

The copy has every collection, index, user, policy and setting, and the audit
log. Rows whose time to live is over are copied too. After the first start, the
server may remove these rows, and old versions that nothing needs, as usual. The
copy starts with empty write-ahead logs and an empty query cache. The slow log
stays in the old folder.

The copy also has the commits and the old versions of rows. `AS OF` queries
return the same rows as before, also for a time before the repair. The secrets
and passwords in old versions are repaired too, and `VERIFY_PASSWORD` accepts
the correct password for those versions. The repair does not add a commit.

The command counts the rows of the new file before the new folder appears. If a
row is missing, the command stops with an error and there is no new folder.

Hashing is slow on purpose, so a table with many passwords takes time. The
command exits with status 1 if it can't repair every row. It then lists the
tables, and the affected rows need new values:

- rows of a ledger, because a change would break its hash chain;
- a `PASSWORD` column that holds a hash from another product, such as bcrypt;
- a value that is neither encrypted nor marked as readable.

The command refuses databases with a primary-replica or serverless storage
folder, and databases with an encrypted pager. For a primary, use the steps
below.

## A primary with replicas

A primary keeps its last transactions for the replicas in `data.rdb` and in the
folder `data.primary-replica`. The command can't repair them there. It refuses
the data folder of a primary, so you repair a copy without that folder, and the
replicas start again from the repaired primary:

1. Replace the affected passwords and secrets, as in step 1 of the first list.
   Then stop the replicas and the primary, and copy the whole data folder. This
   copy is your way back.
2. Start the primary again with the old version and without replicas. If you have
   already upgraded, use the new version here. Make a few small writes without
   secrets. They replace the last transactions in `data.rdb`:

   ```sql
   CREATE TABLE before_repair (id INTEGER);
   INSERT INTO before_repair (id) VALUES (1);
   INSERT INTO before_repair (id) VALUES (2);
   ```

   Without these writes, the repair stops with an error that names `data.rdb`.
3. Stop the primary. Copy the data folder again, but leave out
   `data.primary-replica`.
4. Repair the second copy with the command from step 4 of the first list. Give
   its `data.rdb` as `--source`. The command must end with exit status 0.

   If it stops with `invalid physical metadata JSON`, start this version once with
   the second copy, as described there. Leave out `--role primary` and every other
   replication option. Otherwise the server creates `data.primary-replica` again,
   and the command refuses the copy. Stop the server and repeat this step.
5. Start the primary with the repaired folder and check the rows.
6. Make a new backup and test it, as in step 6 of the first list.
7. Build every replica again, one at a time, with a new, empty folder. **First
   check the size of your database:** with the default settings, a new replica
   doesn't start if the primary has more than about 8 MB of rows. Follow
   [Before you start a new replica](../deployment/replication.md#before-you-start-a-new-replica).
   With more than 700 MB of rows, run the primary without replicas for now.
8. When everything works, delete the old data folder, both copies, the old
   replica folders and the old backups. Delete the old replica folders also if
   your database is too large for a new replica: they contain the readable
   values.
