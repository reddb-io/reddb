# Native SQL types versus TEXT after PR 3115

Among the 53 types compared with TEXT, eight used more allocated space for the historical sample in the paged profile and nine in the default embedded profile. PASSWORD had the largest excess over plaintext in both profiles. Storing the same salted hashes as TEXT tied PASSWORD in both. Among the ordinary types in this matrix, CRON had the largest paged excess (+96 KiB), and INTEGER and BIGINT storing 42 had the largest embedded excess (+284 KiB each). Large INTEGER values reversed the result. ROWREF, VECTORREF, DOCREF and ARRAY saved disk in both profiles.

The largest excess in the extended measurements was a paged 128-dimensional VECTOR with repeating fractional coordinates (+6.78 MiB, +153.8%). Varying the order of the coordinates to create 4,096 distinct vectors still produced a +133.1% excess. With irregular float32 coordinates, the native paged file was 52.2% smaller. The cell-level measurements below identify an opportunity to try the existing lossless encoder on compressible native vectors below the current threshold.

Engine revision `f4e0f5327` includes the merged reference JOIN changes. This audit measures the complete closed storage footprint. Each cell in the matrix represents two new 4,096-row single-column databases with no user index. The input is the same specimen used by the earlier 54-type audit, repeated in every row. For PASSWORD and SECRET the normal write path creates an independent salt or nonce per row.

The SQL writer inserts batches of 256, checkpoints, scans the complete column and exits. The driver measures every resulting file, including the WAL, before a separate process reopens and verifies the count, runtime type and fingerprint of all sorted encoded values. VECTOR and ARRAY use structured parameters, JSON uses an object literal, and ENUM specifies its labels. TEXT holds the original UTF-8 input, including its original spelling. The evaluator also writes the very same salted PASSWORD hashes into a second TEXT database. This is a fixture comparison. Value length, numeric range, cardinality and storage profile can change the ranking.

## Full matrix

Each delta is native minus TEXT in allocated KiB, with the percentage relative to the complete TEXT control. Positive values mean that the native database used more disk. Ties use actual NTFS allocation, including page or filesystem rounding. The raw records also give the logical byte lengths and the portable field lengths. The latter may differ from the compact field representation in a page or snapshot. TEXT is included as a control for the 53 other public SQL types. Unknown, Nullable and the transparent compressed representations TextZstd and BlobZstd are internal catalog entries.

| SQL type | Input | Reopened type | Paged delta, KiB | Embedded delta, KiB |
|---|---|---|---:|---:|
| INTEGER | `42` | Integer | +64 (+2.1%) | +284 (+38.2%) |
| UINT | `1234` | UnsignedInteger | +32 (+1.0%) | +36 (+3.6%) |
| FLOAT | `3.125` | Float | 0 | +24 (+2.4%) |
| TEXT | `red` | Text | 0 | 0 |
| BLOB | `hello` | Blob | 0 | 0 |
| BOOLEAN | `true` | Boolean | -64 (-2.1%) | -264 (-26.6%) |
| TIMESTAMP | `1796210000` | Timestamp | -64 (-2.0%) | -32 (-3.0%) |
| DURATION | `60000` | Duration | 0 | +24 (+2.4%) |
| IPADDR | `192.168.100.200` | IpAddr | -160 (-4.9%) | -76 (-7.1%) |
| MACADDR | `aa:bb:cc:dd:ee:ff` | MacAddr | -192 (-5.8%) | -88 (-8.1%) |
| VECTOR | `[0.5,1.5]` | Vector | 0 | -12 (-1.1%) |
| JSON | `{"a":42}` | Json | 0 | 0 |
| UUID | `550e8400-e29b-41d4-a716-446655440000` | Uuid | -352 (-9.7%) | -164 (-13.3%) |
| NODEREF | `alpha` | NodeRef | 0 | 0 |
| EDGEREF | `edge-1` | EdgeRef | 0 | 0 |
| VECTORREF | `vectors#42` | VectorRef | -160 (-5.0%) | -92 (-8.7%) |
| ROWREF | `samples#42` | RowRef | -160 (-5.0%) | -92 (-8.7%) |
| COLOR | `#88aaff` | Color | -64 (-2.0%) | -284 (-27.6%) |
| EMAIL | `Ana@Example.COM` | Email | 0 | 0 |
| URL | `https://example.com/x` | Url | 0 | 0 |
| PHONE | `+55 (11) 98765-4321` | Phone | -192 (-5.8%) | -84 (-7.6%) |
| SEMVER | `12.34.56` | Semver | -64 (-2.0%) | -284 (-27.4%) |
| CIDR | `192.168.100.0/24` | Cidr | -192 (-5.8%) | -88 (-8.1%) |
| DATE | `2024-02-29` | Date | -96 (-3.0%) | -308 (-29.1%) |
| TIME | `23:59:59` | Time | -64 (-2.0%) | -284 (-27.4%) |
| DECIMAL | `1234.5678` | Decimal | -32 (-1.0%) | -20 (-1.9%) |
| ENUM | `running` | Enum | -80 (-2.5%) | -300 (-29.2%) |
| ARRAY | `[1,2,3]` | Array | -32 (-1.0%) | -276 (-26.8%) |
| TIMESTAMPMS | `2024-02-29T12:00:00Z` | TimestampMs | -224 (-6.7%) | -76 (-6.9%) |
| IPV4 | `192.168.100.200` | Ipv4 | -160 (-4.9%) | -316 (-29.6%) |
| IPV6 | `2001:db8:85a3:1234:1234:8a2e:370:7334` | Ipv6 | -352 (-9.7%) | -176 (-14.1%) |
| SUBNET | `192.168.100.0/24` | Subnet | -160 (-4.8%) | -52 (-4.8%) |
| PORT | `443` | Port | -64 (-2.1%) | -16 (-2.1%) |
| LATITUDE | `-23.5505209` | Latitude | -128 (-4.0%) | -304 (-28.8%) |
| LONGITUDE | `-46.6333089` | Longitude | -128 (-4.0%) | -304 (-28.8%) |
| GEOPOINT | `-23.5505209,-46.6333089` | GeoPoint | -288 (-8.4%) | -112 (-9.8%) |
| COUNTRY2 | `br` | Country2 | -32 (-1.0%) | -8 (-1.1%) |
| COUNTRY3 | `bra` | Country3 | -32 (-1.0%) | -8 (-1.1%) |
| LANG2 | `PT` | Lang2 | -32 (-1.0%) | -8 (-1.1%) |
| LANG5 | `pt-BR` | Lang5 | -32 (-1.0%) | -12 (-1.2%) |
| CURRENCY | `brl` | Currency | -32 (-1.0%) | -8 (-1.1%) |
| COLOR_ALPHA | `#88aaffcc` | ColorAlpha | -64 (-2.0%) | -296 (-28.2%) |
| BIGINT | `42` | BigInt | +64 (+2.1%) | +284 (+38.2%) |
| KEYREF | `inventory:widget` | KeyRef | 0 | 0 |
| DOCREF | `inventory#42` | DocRef | -192 (-5.9%) | -112 (-10.6%) |
| TABLEREF | `inventory` | TableRef | 0 | 0 |
| PAGEREF | `4096` | PageRef | 0 | -240 (-24.2%) |
| SECRET | `placeholder` | Secret | +448 (+13.8%) | +208 (+19.7%) |
| PASSWORD | `placeholder` | Password | +1,376 (+42.5%) | +1,132 (+107.2%) |
| ASSETCODE | `btc` | AssetCode | 0 | 0 |
| MONEY | `BRL 123.45` | Money | +32 (+1.0%) | -8 (-0.8%) |
| DECIMAL_TEXT | `123.4500` | DecimalText | 0 | 0 |
| TEMPERATURE | `23.75 C` | Temperature | +32 (+1.0%) | +20 (+1.9%) |
| CRON | `*/5 * * * *` | Cron | +96 (+3.0%) | +36 (+3.4%) |

## Totals

| Profile | Larger | Same allocation | Smaller |
|---|---:|---:|---:|
| paged | 8 | 14 | 31 |
| embedded | 9 | 10 | 34 |

## Equivalent password protection

The 11-byte input produced a 97-byte Argon2id PHC string. With their tag and length prefix, the persisted password and the same hash stored as TEXT each used 99 portable field bytes, versus 13 bytes for the input stored as TEXT. The SECRET fixture used a fresh 12-byte nonce and a 16-byte AES-GCM authentication tag per value. [Password representation](../../../crates/reddb-types/src/value_codec.rs) · [Secret writer](../../../crates/reddb-server/src/runtime/impl_dml_crypto.rs)

| Profile | Plain input as TEXT, allocated KiB | PASSWORD, allocated KiB | Same hashes as TEXT, allocated KiB |
|---|---:|---:|---:|
| paged | 3,236 | 4,612 | 4,612 |
| embedded | 1,056 | 2,188 | 2,188 |

## Sensitivity to the input

The following additional cases use the same row count, DDL, write path and TEXT controls. Both 128-component vectors contain exactly representable float32 values.

| Type | Input | Paged delta, KiB | Embedded delta, KiB |
|---|---|---:|---:|
| ARRAY | `[9223372036854775807,9223372036854775806,9223372036854775805]` | -608 (-15.1%) | -740 (-39.2%) |
| DOCREF | `inventory#18446744073709551615` | -384 (-10.9%) | -208 (-17.2%) |
| FLOAT | `1.2345678901234567` | -192 (-5.8%) | -76 (-6.9%) |
| INTEGER | `9223372036854775807` | -192 (-5.8%) | -84 (-7.6%) |
| ROWREF | `samples#18446744073709551615` | -352 (-10.1%) | -188 (-15.8%) |
| VECTOR | `128 fractional coordinates` | +6,944 (+153.8%) | -8,440 (-60.1%) |
| VECTOR | `128 zeros` | +4,160 (+57.1%) | +1,168 (+26.4%) |
| VECTORREF | `vectors#18446744073709551615` | -352 (-10.1%) | -188 (-15.8%) |

## Why the paged 128-dimensional VECTOR can lose

With the repeating 17-coordinate pattern the input text was 1,072 UTF-8 bytes, versus 512 bytes for the 128 float32 coordinates. The paged B-tree decides whether to try LZ4 **per encoded row**. At or below 1,024 bytes it keeps the raw cell. The 559–561-byte native row payload was below this threshold. The equivalent text row payload was 1,119–1,121 bytes and qualified for compression. An independent paged write and reopen produced 8,192 matching-size cell slots per arm. The native slots used 560–562 bytes, and the compressed text slots used 140–145 bytes including the cell flag. Slot counts refer to physical contents, not unique SQL rows. [Storage decision](../../../crates/reddb-engine/src/storage/btree/value_layout.rs) · [Compression threshold](../../../crates/reddb-file/src/btree_value_layout.rs)

The existing LZ4 encoder, applied separately to those exact native cell payloads, reduced them to 124–125 bytes including the flag. Each payload decoded byte-for-byte to its original value. This is a cell-level experiment; it does not measure a production database with a changed policy or its CPU cost. [Cell measurements](../../../bench/results/native-type-disk-2026-12-03/vector-cells.json)

To isolate repetition across rows from repetition inside each vector, the cardinality run permuted the first eight coordinates. This preserved every row's input length and set of float32 values. A second pattern used 128 seeded pseudorandom float32 coordinates rendered with nine significant digits. The same permutations produced 4,096 distinct vectors.

| Coordinates | Distinct rows | Profile | Native allocated KiB | TEXT allocated KiB | Native delta |
|---|---:|---|---:|---:|---:|
| Repeating fractions | 1 | embedded | 5,600 | 14,040 | -60.1% |
| Repeating fractions | 1 | paged | 11,460 | 4,516 | +153.8% |
| Repeating fractions | 32 | embedded | 5,600 | 14,040 | -60.1% |
| Repeating fractions | 32 | paged | 11,460 | 4,852 | +136.2% |
| Repeating fractions | 4,096 | embedded | 5,600 | 14,040 | -60.1% |
| Repeating fractions | 4,096 | paged | 11,460 | 4,916 | +133.1% |
| Irregular fractions | 4,096 | embedded | 5,600 | 14,224 | -60.6% |
| Irregular fractions | 4,096 | paged | 11,460 | 23,956 | -52.2% |

[Cardinality and irregular-coordinate samples](../../../bench/results/native-type-disk-2026-12-03/vector-cardinality.jsonl)

## Reproduction

Build the example with `cargo build --release --locked -p reddb-io-server --example native_type_disk_audit`. Run `python bench/query/native_type_disk_audit.py WORKER results.jsonl` with the resulting binary. Use `--case "TYPE|sample"` to override the specimen and `--rows N` to repeat at a different row count. For the cardinality run, pass the recorded VECTOR sample and add `--vector-cardinality 32` or `--vector-cardinality 4096`. The paged profile is PrimaryReplicaDev and the embedded profile uses the default persistent options. The Windows allocation measurement uses GetFileInformationByHandleEx(FileStandardInfo).

[All 54 types](../../../bench/results/native-type-disk-2026-12-03/all-types.jsonl) · [Range and dimensionality checks](../../../bench/results/native-type-disk-2026-12-03/ranges.jsonl)
