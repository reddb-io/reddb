---
"@reddb-io/cli": patch
---

Keep direct RedWire WebSocket sessions open after the HTTPS upgrade on `/redwire`.
Count the connection as active until the WebSocket closes.
