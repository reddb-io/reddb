---
"@reddb-io/cli": patch
---

After a server of a cluster dies, the server that takes over its data now has every confirmed write. Before, the leader could choose a copy by positions that were older than the last writes. It now asks the copies after the dead server has lost its right to write, and waits until enough of them have answered: with three copies, both others. If one of them is missing too, this part of the data takes no writes until it is back (B-1105).

A write that the copies store only after the owner's lease has ended is now answered as uncertain, not as confirmed. A server that comes back takes writes only after it has heard from the leader.
