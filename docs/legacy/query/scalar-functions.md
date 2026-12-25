# Scalar Functions

Scalar functions operate on individual values and can be used in SELECT projections. They evaluate once per row, unlike aggregate functions (COUNT, SUM, AVG) which operate across rows.

A call of a function that does not exist is an error in every statement:
`function <name> does not exist`. A wrong number of arguments is an error too:
`function lower takes 1 argument, not 2`. The statement changes nothing.

In a condition (`WHERE`, `ON`), an argument of a type that the function doesn't
take is also an error. A document field has no declared type: a document with
another type there matches neither the condition nor `NOT (…)` around it. In the `SELECT` list, many functions answer `NULL` for it.

For persisted operations authored by applications, see [Stored RQL Functions](/query/stored-functions.md). Those definitions are invoked with `CALL`.

---

## Geographic Functions

| Function | Arguments | Returns | Description |
|:---------|:----------|:--------|:------------|
| `GEO_DISTANCE(col, lat, lon)` | GeoPoint column + two numbers | Float (km) | Haversine great-circle distance |
| `GEO_DISTANCE_VINCENTY(col, lat, lon)` | GeoPoint column + two numbers | Float (km) | WGS-84 geodesic distance (sub-mm accuracy) |
| `GEO_BEARING(col, lat, lon)` | GeoPoint column + two numbers | Float (degrees) | Initial bearing [0, 360) |
| `GEO_MIDPOINT(col1, col2)` | Two GeoPoint columns | GeoPoint | Geographic midpoint on great-circle arc |

Aliases: `HAVERSINE(...)` = `GEO_DISTANCE(...)`, `VINCENTY(...)` = `GEO_DISTANCE_VINCENTY(...)`

### Writing a point

Write a fixed point as two numbers, latitude first: `GEO_DISTANCE(location, 48.8566, 2.3522)`.
`GEO_DISTANCE` also accepts a second column: `GEO_DISTANCE(departure, arrival)`.

### Examples

```sql
-- Nearest stores
SELECT name, GEO_DISTANCE(location, -23.55, -46.63) AS dist_km
FROM stores
ORDER BY dist_km
LIMIT 10

-- Bearing to headquarters
SELECT branch, GEO_BEARING(coords, 40.71, -74.00) AS heading
FROM offices

-- Midpoint between origin and destination
SELECT flight_id, GEO_MIDPOINT(departure, arrival) AS waypoint
FROM flights
```

---

## String Functions

| Function | Arguments | Returns | Description |
|:---------|:----------|:--------|:------------|
| `UPPER(col)` | Text column | Text | Convert to uppercase |
| `LOWER(col)` | Text column | Text | Convert to lowercase |
| `CONCAT(expr, ...)` | Expressions | Text | Join values and skip SQL `NULL` arguments |
| `LENGTH(col)` | Text, Blob, or Array column | Integer | Length in characters, bytes, or elements |

### Examples

```sql
SELECT UPPER(name) FROM users
SELECT LOWER(email) FROM contacts
SELECT name, LENGTH(description) AS desc_len FROM products
```

### Concatenating nullable values

In a `SELECT` list, you can put a number on either side of `||`. If any
part of the chain is SQL `NULL`, the whole result is `NULL`. Use `CONCAT`
to skip missing parts.

```sql
CREATE TABLE parts (n INT, big BIGINT, f FLOAT, amount DECIMAL,
                    active BOOLEAN, day DATE, label TEXT);
INSERT INTO parts (n, big, f, amount, active, day, label)
VALUES (7, 9007199254740993, 2.5, '1.23', true, '2024-02-29', 'item');

SELECT n || label AS v FROM parts;
SELECT label || n AS v FROM parts;
SELECT label || NULL || n AS v FROM parts;
SELECT CONCAT(label, NULL, n) AS v FROM parts;
```

The first two queries return `'7item'` and `'item7'`. The third returns
SQL `NULL`. The fourth skips the middle argument and returns `'item7'`.

```sql
SELECT big || ':' || f AS v FROM parts;
SELECT amount || ':' || active || ':' || day AS v FROM parts;
```

The results are `'9007199254740993:2.5'` and `'1.2300:true:2024-02-29'`.

To supply a fallback, use `COALESCE`. With table `t` from
[Updating nullable values](update.md#updating-nullable-values), compare
these expressions for `id = 2`, where `a` is `NULL`.

```sql
SELECT id, CAST(a AS TEXT) || 'x' AS v FROM t;
SELECT id, CONCAT(CAST(a AS TEXT), 'x') AS v FROM t;
SELECT id, COALESCE(CAST(a AS TEXT), 'none') AS v FROM t;
```

`CAST(a AS TEXT)` preserves SQL `NULL`. The three queries give `NULL`,
`'x'` and `'none'` for that row. For `id = 1` they give `'7x'`, `'7x'` and `'7'`.

---

## Numeric Functions

| Function | Arguments | Returns | Description |
|:---------|:----------|:--------|:------------|
| `ABS(col)` | Integer or Float column | Same type | Absolute value |
| `ROUND(col)` | Float or Decimal column | Same type | Round to nearest integer |
| `ROUND(col, places)` | Integer, Float or Decimal column; whole number | Same type | Round to that many decimal places; `-2` rounds to hundreds. Halves round away from zero |

### Examples

```sql
SELECT name, ABS(balance) AS abs_balance FROM accounts
SELECT item, ROUND(price) AS rounded_price FROM products
SELECT category, ROUND(AVG(price), 2) AS average_price FROM products GROUP BY category
```

---

## Financial Functions

These functions work with the native `Money` and `AssetCode` types.

| Function | Arguments | Returns | Description |
|:---------|:----------|:--------|:------------|
| `MONEY(text)` | Single text value | `Money` | Parse a money literal such as `'BTC 0.125'` or `'USD:1.23'` |
| `MONEY(asset, amount)` | Asset + amount | `Money` | Build a `Money` value from two arguments |
| `MONEY_ASSET(money)` | `Money` | `AssetCode` | Extract the asset code |
| `MONEY_MINOR(money)` | `Money` | `BigInt` | Extract integer minor units |
| `MONEY_SCALE(money)` | `Money` | `Integer` | Extract the explicit decimal scale |

### Accepted `MONEY(...)` Forms

```sql
MONEY('BRL 10.99')
MONEY('0.00012345 BTC')
MONEY('USD:1.23')
MONEY('BTC', '0.125')
MONEY(asset_code, amount_text)
```

### Examples

```sql
-- Construct a Money value inline
SELECT MONEY('BTC 0.125') AS balance
FROM wallets
LIMIT 1
```

```sql
-- Build from separate fields
SELECT wallet_id,
       MONEY(asset_code, amount_text) AS balance
FROM imported_wallets
```

```sql
-- Extract native fields from a Money column
SELECT wallet_id,
       MONEY_ASSET(balance) AS asset,
       MONEY_MINOR(balance) AS minor_units,
       MONEY_SCALE(balance) AS scale
FROM wallets
```

```sql
-- Filter on extracted parts
SELECT wallet_id, balance
FROM wallets
WHERE MONEY_ASSET(balance) = 'USDT'
```

### Notes

- `Money` stores exact values as `asset_code + minor_units + scale`.
- This avoids float rounding in storage and query evaluation.
- `MONEY_MINOR(...)` is the right function when you need exact integer arithmetic or stable ordering over stored units.

---

## JSON Functions

These functions operate on JSON values and JSON text in expression positions.

| Function | Arguments | Returns | Description |
|:---------|:----------|:--------|:------------|
| `JSON_PARSE(text)` | Text containing valid JSON | Json | Explicit string-to-JSON conversion; invalid JSON is a runtime error |
| `JSON_EXTRACT(json, path)` | Json or JSON text, path text | Text | Value at path, serialized as JSON text |
| `JSON_EXTRACT_TEXT(json, path)` | Json or JSON text, path text | Text | Value at path, with scalar strings unquoted |
| `JSON_SET(json, path, value)` | Json or JSON text, path text, value | Json | Return a new JSON value with the path set |
| `JSON_ARRAY_LENGTH(json)` | Json or JSON text | Integer | Top-level array length, or NULL |
| `JSON_TYPEOF(json)` | Json or JSON text | Text | JSON type name |
| `JSON_VALID(text)` | Text | Boolean | Whether the text parses as JSON |

```sql
SELECT JSON_EXTRACT(JSON_PARSE(payload_text), '$.user.email') AS email
FROM imported_events
```

---

## General Functions

| Function | Arguments | Returns | Description |
|:---------|:----------|:--------|:------------|
| `COALESCE(expr1, expr2, ...)` | Two or more expressions | First non-null | Returns the first non-NULL argument |

### Examples

```sql
SELECT COALESCE(nickname, full_name) AS display_name FROM users
SELECT COALESCE(phone, email, 'no contact') AS contact FROM customers
```

---

## Using with Aliases and ORDER BY

All scalar functions support the `AS` alias syntax. The alias can then be used in `ORDER BY`:

```sql
SELECT name, GEO_DISTANCE(location, -23.55, -46.63) AS dist
FROM stores
ORDER BY dist
LIMIT 20
```

---

## Sketch Rollup Finalizers (Tier B Analytics)

Scalar functions that finalize binary sketch states produced by `HLL_STATE` / `HLL_MERGE` and `TDIGEST_STATE` / `TDIGEST_MERGE` (ADR 0087):

| Function | Arguments | Returns | Description |
|:---------|:----------|:--------|:------------|
| `HLL_COUNT(state)` | Binary `Blob` from `HLL_STATE` / `HLL_MERGE` | `Integer` | Approximate distinct count from a HyperLogLog state blob (or `NULL` on invalid/null input) |
| `TDIGEST_QUANTILE(state, p)` | Binary `Blob` from `TDIGEST_STATE` / `TDIGEST_MERGE`, quantile `p ∈ [0.0, 1.0]` (default `0.5`) | `Float` | Approximate quantile from a T-Digest state blob (or `NULL` on empty/invalid input) |

```sql
SELECT
  day,
  HLL_COUNT(HLL_MERGE(users_hll)) AS daily_unique_users,
  TDIGEST_QUANTILE(TDIGEST_MERGE(latency_td), 0.99) AS daily_p99_ms
FROM hourly_rollup
GROUP BY day;
```

---

## Aggregate vs Scalar

| Type | Operates on | Examples |
|:-----|:------------|:--------|
| **Aggregate** | All rows → single value | `COUNT(*)`, `SUM(col)`, `AVG(col)`, `MIN(col)`, `MAX(col)`, `APPROX_COUNT_DISTINCT(col)`, `APPROX_PERCENTILE(col, p)`, `APPROX_TOP_K(col, k)`, `HLL_STATE(col)`, `HLL_MERGE(state)`, `TDIGEST_STATE(col)`, `TDIGEST_MERGE(state)` |
| **Scalar** | One row → one value | `GEO_DISTANCE(...)`, `UPPER(...)`, `ABS(...)`, `COALESCE(...)`, `HLL_COUNT(state)`, `TDIGEST_QUANTILE(state, p)` |

You can mix scalar and non-function columns in the same SELECT:

```sql
SELECT name, city, GEO_DISTANCE(location, -23.55, -46.63) AS dist
FROM stores
ORDER BY dist
```

You cannot currently mix aggregate and scalar functions in the same query (use a subquery or two separate queries).

---

## Temperature Functions

The native [TEMPERATURE](../types/temperature.md) value carries its unit and an
exact decimal representation.

| Function | Returns | Description |
|:---------|:--------|:------------|
| `TEMPERATURE(text)` | `TEMPERATURE` | Construct from text such as `'20 C'`; invalid input returns `NULL` |
| `TEMPERATURE_UNIT(value)` | `TEXT` | Return the stored unit: `C`, `F`, or `K` |
| `TEMPERATURE_VALUE(value, unit)` | `DOUBLE` | Explicitly convert to an approximate numeric value |

Use `CAST('20 C' AS TEMPERATURE)` for validation that raises an error.
