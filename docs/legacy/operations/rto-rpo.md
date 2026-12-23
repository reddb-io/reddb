# RTO and RPO

This page says how much data you can lose in each kind of failure (**RPO**), and
what decides how long the recovery takes (**RTO**). It only covers what has been
tested.

| Failure | Data you lose | How to recover |
|---|---|---|
| The server process stops or is killed, the disk is fine | No confirmed write | Start the server again |
| The disk or volume is lost | Everything written after the newest backup | [Restore the backup](backup.md#restore-a-backup) |
| Data was changed or deleted by mistake | Depends on how you repair it | Open an older backup in another folder and copy the rows back |

## The disk is lost

Your backup interval is your RPO. With a stopped copy every night, you can lose
up to one day.

An online backup can run more often, but only
[some setups support it](backup.md#online-backup). It also only brings back the
moment of the backup. Restoring to any moment in between doesn't work yet.

## Recovery time

There are no general numbers for it, because it depends on the size of the
database, the disk and the network. Measure it with your own data: restore your
newest backup on another machine, start a server on it, and count the rows.
Repeat this regularly. It also proves that the backup works.

## Not covered here

- **A power cut.** With `async` durability, the newest confirmed writes can be
  lost.
- **Switching to a replica.** Failover is manual. See
  [Replication](../deployment/replication.md).
- **A damaged disk.** RedDB checks every page and refuses to load a damaged one.
  It doesn't repair it. Restore a backup.
