---
"@reddb-io/cli": patch
---

Guard logins against brute force: from the 5th consecutive failed login on an account the next attempt waits 1 s per further failure (capped at 30 s) and is refused with `429` and `Retry-After` until then, SCRAM logins over RedWire and the PostgreSQL wire are covered, and operators can opt in to fail2ban-style source bans (`REDDB_AUTH_BAN_SOURCE=on`) and to an account lock, list and lift bans under `/admin/auth/login-guard`, and watch new `reddb_auth_login_*` metrics and `auth.login_ban` ledger events.
