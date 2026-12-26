---
"@reddb-io/cli": patch
---

The helpers of the Dart, .NET, Java, Kotlin, PHP, C++ and Zig clients return a large whole number and a `DECIMAL` as a value of the language, with all digits. Before, a row held `{"$int":"9007199254740993"}` and `{"$decimal":"123.4567"}` (B-1178). Dart, PHP and C++ have no exact decimal type and return a `DECIMAL` as its digits; Zig returns it as a `number_string`.
