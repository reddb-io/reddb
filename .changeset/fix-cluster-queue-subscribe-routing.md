---
"reddb-io-server": patch
---

Route RedWire `QueueSubscribe` and live `QUEUE READ ... WAIT` group resolution and claims through the cluster coordinator on non-owner cluster nodes, short-circuit `COUNT 0` validation probes without lock or WAL overhead, and bound empty subscription parks with an adaptive remote-wake horizon (`2ms`–`50ms`) plus immediate local push wakeups so cross-node binary queue streaming works seamlessly on sharded clusters.
