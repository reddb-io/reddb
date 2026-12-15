# Locale Types

Types for internationalization, country codes, languages, and currencies.

## Country2

ISO 3166-1 alpha-2 country code (2 bytes). Examples: `US`, `BR`, `DE`, `JP`.

Use `BR` as a short **country key** and keep translated names in a shared catalog so translations can change independently.

```sql
CREATE TABLE users (country Country2)
```

```rust
Value::Country2("BR")
```

## Country3

ISO 3166-1 alpha-3 country code (3 bytes). Examples: `USA`, `BRA`, `DEU`, `JPN`.

Use a **mapping table** to convert a three-letter feed to two letters. Truncating `BRA` works by chance, but `AUT` maps to `AT`. The truncated value `AU` identifies Australia.

```rust
Value::Country3("BRA")
```

## Lang2

ISO 639-1 language code (2 bytes). Examples: `en`, `pt`, `de`, `ja`.

Use `pt` as the **fallback language** for Portuguese speakers when a regional translation is missing.

```sql
CREATE TABLE content (language Lang2 NOT NULL)
```

```rust
Value::Lang2("pt")
```

## Lang5

IETF language tag (5 bytes). Examples: `en-US`, `pt-BR`, `de-DE`, `ja-JP`.

Try `pt-BR` for a **regional guide** before falling back to `pt`.

```rust
Value::Lang5("pt-BR")
```

## Currency

ISO 4217 currency code (3 bytes). Examples: `USD`, `BRL`, `EUR`, `JPY`.

Label a **fare column** with `EUR` when the amounts share a common scale. The code alone carries no amount or exchange rate.

```sql
CREATE TABLE prices (currency Currency NOT NULL)
```

```rust
Value::Currency("BRL")
```

Use `Currency` when the domain is strictly fiat ISO 4217. For crypto or mixed-asset ledgers, use
`AssetCode` or `Money`.

## AssetCode

Validated uppercase asset identifier for fiat or crypto symbols. Examples: `USD`, `BTC`, `ETH`,
`USDT`, `STETH`.

A **balance catalog** can name both EUR and BTC. Keep the asset identifier on its own when there is no amount yet.

```sql
CREATE TABLE balances (asset AssetCode NOT NULL)
```

```rust
Value::AssetCode("BTC")
```

`AssetCode` is more general than `Currency`: it accepts normalized asset symbols beyond 3-letter
ISO 4217 codes.

## Money

Store the **amount and asset** together when a quote travels between services. RedDB represents `BRL 10.99` with three fields.

- `asset_code` identifies the asset, here `BRL`.
- `minor_units` holds the signed integer `1099`.
- `scale` sets the number of decimal places, here `2`.

This avoids float rounding in storage and supports both fiat and crypto.

```sql
CREATE TABLE balances (
  balance Money NOT NULL
)
```

Accepted text coercions:

- `BRL 10.99`
- `0.00012345 BTC`
- `USD:1.23`

Internally:

- `BRL 10.99` -> `asset_code=BRL`, `minor_units=1099`, `scale=2`
- `BTC 0.00012345` -> `asset_code=BTC`, `minor_units=12345`, `scale=8`

Query helpers:

- `MONEY('BTC 0.125')`
- `MONEY('BTC', '0.125')`
- `MONEY_ASSET(balance)`
- `MONEY_MINOR(balance)`
- `MONEY_SCALE(balance)`

See [Scalar Functions](/query/scalar-functions.md#financial-functions).

## Example: Multi-Locale Product Catalog

```sql
CREATE TABLE products (
  name Text NOT NULL,
  price Decimal NOT NULL,
  currency Currency NOT NULL,
  origin Country2,
  language Lang5 DEFAULT 'en-US'
)
```

## Example: Fiat + Crypto Pricing

```sql
CREATE TABLE quotes (
  base AssetCode NOT NULL,
  quote AssetCode NOT NULL,
  mid_price Money NOT NULL,
  venue Text
)
```
