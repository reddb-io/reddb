---
"@reddb-io/cli": patch
---

A node that is created together with edges to other nodes (`links.nodes` over HTTP, gRPC and in the bulk call) now sends these edges to the replicas. Before, a connected replica got only the node, and graph queries on it missed the edges. The node and its edges are also stored together now: all of them or none. A replica that already misses edges gets them only with a new copy of the primary: stop it, delete its data folder and start it again (B-932).
