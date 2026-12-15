# Locale Types

Types for internationalization, country codes, languages, and currencies.

## Country2

Normalize `br` from a booking form to <mark>BR</mark>. Store the two-byte country key on the booking and look up translated names separately. Try `bra` to see the length check.

```sql run Normalize a booking country
SELECT CAST('br' AS COUNTRY2) AS country
```

## Country3

A partner sends the three-letter code for Austria. The normalized result is <mark>AUT</mark>. Use a mapping table to get `AT`. Truncating the code would give `AU`, the code for Australia.

```sql run Read a partner country code
SELECT CAST('aut' AS COUNTRY3) AS partner_code
```

## Lang2

A generic Portuguese guide can serve multiple regions. Normalize the language preference to <mark>pt</mark> and use that two-letter key when the regional guide is missing.

```sql run Choose a fallback translation
SELECT CAST('PT' AS LANG2) AS fallback_language
```

## Lang5

Try the regional translation <mark>pt-BR</mark> first. A five-byte tag keeps the lowercase language and uppercase region together. Change `BR` to `br` to see the casing check.

```sql run Request the Brazilian guide
SELECT CAST('pt-BR' AS LANG5) AS guide_language
```

## Currency

An airport shop labels its entire price list in euros. A three-letter code gives every row the same unit, <mark>EUR</mark>. Changing the label alone would leave the amounts unchanged.

```sql run Label a price list
SELECT CAST('eur' AS CURRENCY) AS price_currency
```

## AssetCode

A wallet catalog lists assets even before a passenger deposits funds. The four-letter symbol becomes <mark>USDT</mark>. Compare with `CURRENCY`, which expects exactly three letters.

```sql run Register a wallet asset
SELECT CAST('usdt' AS ASSETCODE) AS asset
```

## Money

A luggage quote arrives as an amount followed by its currency. Reading the typed value back as text gives <mark>BRL 10.99</mark>. Keep the asset with the amount when quotes cross service boundaries.

```sql run Read a baggage quote
SELECT CAST(CAST('10.99 BRL' AS MONEY)
       AS TEXT) AS luggage_quote
```

The exact representation has three fields.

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
