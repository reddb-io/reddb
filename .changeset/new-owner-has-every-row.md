---
"@reddb-io/cli": patch
---

After a server of a cluster dies, the server that takes over its data now has every confirmed write. Before, the leader could choose a copy by positions that were older than the last writes. It now asks the copies after the dead server has lost its right to write, and waits until enough of them have answered: with three copies, both others. If one of them is missing too, this part of the data takes no writes until it is back (B-1105).

A copy that has restarted and has the newest rows can take over at once. Before, no owner had checked it yet, so the data stayed closed until the old owner came back.

If the owner loses its right to write after it stored a write and before it could confirm it, the answer is now `commit_uncertain`: the result is unknown, so look for the row before you write it again. A server that comes back takes writes only after it has heard from the leader.
