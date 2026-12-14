---
"@reddb-io/cli": patch
"@reddb-io/browser": patch
---

Borrow unescaped SQL text during lexing and avoid temporary string copies in INSERT VALUES on native and WebAssembly builds.
