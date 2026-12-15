# Primitive Types

The core data types for general-purpose storage.

## Integer

Signed 64-bit integer. Range: -9,223,372,036,854,775,808 to 9,223,372,036,854,775,807.

Use a **seat adjustment** of `-2` to remove two seats from sale and `+2` to release them again.

```sql
CREATE TABLE counters (value Integer NOT NULL)
```

```rust
Value::Integer(42)
```

## UnsignedInteger

Unsigned 64-bit integer. Range: 0 to 18,446,744,073,709,551,615.

A cumulative **boarding count** can start at zero. Rejecting negative totals catches a feed that sends adjustments in place of totals.

```rust
Value::UnsignedInteger(1000000)
```

## Float

64-bit IEEE 754 double-precision floating point.

An estimated **delay** of 2.7 minutes is a good fit when a small rounding difference is acceptable.

```rust
Value::Float(3.14159)
```

## Text

Variable-length UTF-8 string. No maximum length.

Preserve the designator `TP007` exactly as printed. Treating the numeric part as a count would lose the leading zeros.

```rust
Value::Text("Hello, RedDB!".into())
```

## Blob

Variable-length binary data. Stored as raw bytes.

Store a **boarding pass PDF** as bytes. This avoids expanding three bytes into four Base64 characters to fit a text field.

```rust
Value::Blob(vec![0xDE, 0xAD, 0xBE, 0xEF])
```

## Boolean

True or false.

A **boarding open** flag answers a yes-or-no question. For several boarding phases, consider an enum.

```rust
Value::Boolean(true)
```

## Json

JSON-like structured data. Accepts any valid JSON object.

An **arrival guide** can include shuttle stops at just a few airports. Keep irregular details together and give frequently filtered fields their own typed columns.

```rust
Value::Json(json!({"key": "value", "nested": {"a": 1}}))
```

## Uuid

128-bit universally unique identifier (v4).

Offline kiosks can assign **booking IDs** before they synchronize. A UUID avoids coordinating a shared sequence at ticket issue time.

```rust
Value::Uuid("550e8400-e29b-41d4-a716-446655440000".parse()?)
```

## Color / ColorAlpha

RGB (3 bytes) and RGBA (4 bytes) color values.

Use three channels for a solid **route color**. Add opacity when the map should show streets through a translucent overlay.

```rust
Value::Color(0xFF, 0x00, 0x00)      // Red
Value::ColorAlpha(0xFF, 0x00, 0x00, 0x80)  // Semi-transparent red
```

## Email

Validated email address, stored lowercase.

Normalize a **receipt address** when writing a booking. A valid format cannot tell you who controls the mailbox.

```rust
Value::Email("alice@example.com".into())
```

## Url

Validated URL.

Check the structure of a **check-in link** during import. The airline can change its destination later, so availability still needs a separate check.

```rust
Value::Url("https://example.com/api".into())
```

## Phone

Phone number stored as digits.

Keep **contact numbers** in a common digit format for lookup. Preserve extensions and the original formatting separately when needed.

```rust
Value::Phone(15551234567)
```

## Semver

Semantic version packed into a single `u32`: `major * 1,000,000 + minor * 1,000 + patch`.

Compare **kiosk software** by version component. `1.10.0` follows `1.9.0` even though a text sort can put it first.

```rust
Value::Semver(1, 2, 3)  // "1.2.3"
```

## Decimal

Fixed-point decimal with configurable precision. Stored as i64.

Keep a **baggage fee** at a fixed scale when all prices use the same currency. At scale two, 19999 represents 199.99 exactly.

```rust
Value::Decimal(19999)  // Represents 199.99 with 2 decimal places
```

## Enum

Enumerated type stored as a u8 variant index.

An index saves repeating labels like **boarding** and **closed** on each flight. Keep the mapping stable across writers.

```rust
Value::Enum(2)  // Third variant (0-indexed)
```

## Array

Homogeneous array of values.

Keep a short list of **seat numbers** with a booking when you read them together. Use separate rows when seats change independently.

```rust
Value::Array(vec![Value::Integer(1), Value::Integer(2), Value::Integer(3)])
```

## BigInt

Alias for signed 64-bit integer, used for large numeric values.

Use this spelling when an upstream schema calls a counter BIGINT. It gives the same signed range as INTEGER here.

```rust
Value::BigInt(9999999999999)
```

## Password

Credentials that must be stored but never retrieved in plaintext. Values are hashed with **argon2id** (64 MB, 3 passes, 4 lanes) before storage, and the hash itself is masked in every output formatter.

```sql
CREATE TABLE users (
  username Text NOT NULL,
  password Password NOT NULL
)

-- Use the PASSWORD(...) literal constructor to mark a value for hashing.
-- The runtime strips the sentinel and applies argon2id before write.
INSERT INTO users (username, password) VALUES ('alice', PASSWORD('MyP@ss123'));

-- VERIFY_PASSWORD(column, candidate) runs argon2id verify against the
-- stored hash and returns a boolean.
SELECT username, VERIFY_PASSWORD(password, 'MyP@ss123') AS ok FROM users;

-- Raw SELECT of the password column never surfaces the plaintext or
-- the hash — every formatter masks Value::Password as '***'.
SELECT username, password FROM users;
```

```rust
// Internal representation: argon2id hash string "argon2id$<salt>$<hash>"
Value::Password(hash_string)
```

Notes:
- `PASSWORD('...')` and `VERIFY_PASSWORD(column, 'candidate')` are the only sanctioned ways to write and match credentials. The plaintext is never stored on disk.
- `Password` columns cannot be indexed, ordered, or aggregated — the value is opaque to the planner by design.
- `Display`, `fmt::Debug`, and JSON output all render masked as `"***"`.

## Secret

Sensitive payloads (API keys, tokens, connection strings) that must live in the database but never leak in plaintext. Reserved for **AES-256-GCM** field-level encryption keyed by the vault's `red.secret.aes_key`.

```sql
CREATE TABLE integrations (
  name Text NOT NULL,
  api_key Secret NOT NULL
)

INSERT INTO integrations (name, api_key)
VALUES ('stripe', SECRET('sk_live_abc'));
```

```rust
// Internal representation: ciphertext bytes (nonce + ciphertext + tag)
Value::Secret(ciphertext_bytes)
```

Notes:
- `SECRET('...')` marks plaintext for encryption on `INSERT` or `UPDATE`.
- Encryption requires a bootstrapped vault AES key and is controlled by `secret.auto_encrypt` in `red.config` (default `true`).
- Reads stay masked as `"***"` unless the runtime has the vault AES key and `secret.auto_decrypt` in `red.config` is enabled.
