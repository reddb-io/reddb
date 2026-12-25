---
"@reddb-io/cli": patch
---

Commands no longer report success when they did nothing. `red insert`, `red get` and `red delete` need `--path` or `--bind` (B-642). `red status` asks the server that `--bind` names (B-643). `red auth` creates and lists users and logs in on a running server, and an unknown subcommand of `red auth` or `red admin` fails (B-278). `red admin cache` accepts the options of `sweep` and `compare-and-set` (B-677).
