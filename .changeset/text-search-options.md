---
"@reddb-io/cli": patch
---

The options of the text search work. `fields` of `POST /text/search` limits the search to these fields, and a name that no searched row has is an error (B-834). `SEARCH TEXT … FUZZY` and `"fuzzy": true` find words with a few wrong letters, after the exact ones (B-833).
