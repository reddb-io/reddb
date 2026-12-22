---
"@reddb-io/cli": patch
---

Fix a database file that could not be opened after a power loss during a commit. Recovery now keeps every confirmed commit, drops the interrupted one and logs a warning that says where the log ended. Files already refused for this reason open again with this version.

A file whose log is damaged before a complete commit is still refused. Converting a standalone file for replication now refuses it too and leaves the original untouched. The error shows the `red salvage` command that recovers such a file. Run it with this version, not an older one.
