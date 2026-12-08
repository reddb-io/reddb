---
"@reddb-io/cli": patch
---

Guard logins against brute force. SCRAM logins over RedWire and the PostgreSQL wire are now rate-limited per principal, with successful exchanges refunded so connection pools are never throttled. Operators whose engine sees real client addresses (`REDDB_AUTH_BAN_SOURCE=on`) get fail2ban-style source bans and a per-account-and-source progressive delay (refused with `429` and `Retry-After`), with an opt-in account lock, ban listing and release under `/admin/auth/login-guard`, new `reddb_auth_login_*` metrics, and `auth.login_ban` ledger events. Every login-protection setting and `auth.session_ttl_secs` can now be changed live by an admin through `red.config` (`SET CONFIG auth.login.*`), with environment variables taking precedence as an operator floor and `SHOW CONFIG auth.login` showing each effective value and its source.
