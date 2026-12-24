# Primitive Types

The core data types for general-purpose storage.

## Integer

A **seat adjustment** can be negative. Subtract two blocked seats from twelve available seats and the desk can still sell <mark>10</mark>. Change `-2` to `2` to release seats instead. `INTEGER` is a signed 64-bit count.

```sql run Update the seats on sale
SELECT 12 + CAST('-2' AS INTEGER) AS seats_left
```

## UnsignedInteger

Two gates submit cumulative boarding counts. The first sends `007` and the second sends `3`. Together they report <mark>10</mark> passengers. Use `UINT` for an unsigned 64-bit total. Try `-1` to see a rejected count.

```sql run Combine two gate counts
SELECT CAST('007' AS UINT) + CAST('3' AS UINT)
       AS boarded
```

## Float

A flight tracker estimates a delay of 2.7 minutes. Multiply by 60 to display <mark>162</mark> seconds. A 64-bit floating-point estimate can tolerate rounding. Use `Money` for a fare that must balance exactly.

```sql run Convert a delay to seconds
SELECT CAST('2.7' AS FLOAT) * 60 AS seconds
```

## Text

Build a **flight designator** from a carrier and a number printed on the ticket. UTF-8 text keeps all three digits in <mark>TP007</mark>. Cast `007` to an integer first and the zeros disappear.

```sql run Print the flight number
SELECT 'TP' || CAST('007' AS TEXT) AS flight
```

## Blob

A boarding pass PDF starts with `%PDF`. Store binary content as bytes to avoid expanding every three bytes into four Base64 characters. The text preview of this sample reports <mark>4 bytes</mark>. It describes the payload without decoding the document.

```sql run Inspect a file signature
SELECT CAST(CAST('%PDF' AS BLOB) AS TEXT)
       AS signature_size
```

## Boolean

The gate feed sends the string `false`. Parse the flag before deciding whether to let a passenger board. The result is <mark>Wait</mark>. Change it to `true` to see the other instruction.

```sql run Choose a boarding message
SELECT CASE WHEN CAST('false' AS BOOLEAN)
       THEN 'Board now' ELSE 'Wait' END AS sign
```

## Json

Only some airport guides include shuttle stops. Store the optional detail with its terminal in **one object**. Look for <mark>B3</mark> in the result. Remove the stop field to model a terminal without a shuttle.

```sql run Read a shuttle stop
SELECT CAST('{"terminal":2,"stop":"B3"}'
       AS JSON) AS arrival
```

## Uuid

Offline kiosks can assign **booking IDs** independently before synchronizing. Import a 128-bit ID from a scanner without separators. Printing it as text restores the groups beginning with <mark>550e8400-</mark>.

```sql run Format a scanned booking ID
SELECT CAST(CAST(
  '550e8400e29b41d4a716446655440000'
  AS UUID) AS TEXT) AS booking
```

## Color

<span id="color-coloralpha"></span>Use three RGB bytes for a solid route line. The map importer normalizes the hex spelling to <mark>#3366CC</mark>. Change the last pair to `00` to remove the blue channel.

```sql run Set a route line color
SELECT CAST('#3366cc' AS COLOR) AS route_line
```

## ColorAlpha

A shaded service area should leave streets visible underneath. The fourth byte in <mark>#3366CC80</mark> sets opacity to roughly half. Replace `80` with `FF` for a fully opaque overlay.

```sql run Shade a service area
SELECT CAST('#3366cc80' AS COLORALPHA)
       AS overlay
```

## Email

Normalize a **receipt address** before matching duplicate bookings. The mixed-case input becomes <mark>desk@example.org</mark>. Address validation alone cannot tell you who controls the mailbox.

```sql run Match a receipt address
SELECT CAST('Desk@EXAMPLE.ORG' AS EMAIL)
       AS receipt_to
```

## Url

Validate a **check-in link** before printing it. The accepted address retains the <mark>/check-in</mark> path. Remove the scheme to test a malformed link. Conversion makes no network request.

```sql run Import a check-in link
SELECT CAST('https://example.org/check-in'
       AS URL) AS check_in
```

## Phone

A passenger and an agent can enter the same contact with different spacing. The country code and digits become <mark>12025550100</mark>. Store an extension or the original formatting separately if the desk needs it.

```sql run Normalize a contact number
SELECT CAST('+1 202 555 0100' AS PHONE)
       AS contact
```

## Semver

A kiosk reports a padded build number. RedDB packs the three components into a 32-bit integer and displays <mark>1.10.3</mark>. Try `1.10` to see why the importer must send the patch number too.

```sql run Read a kiosk software version
SELECT CAST('001.010.003' AS SEMVER) AS build
```

## Decimal

The **baggage fee** has one currency across the entire table. A fixed-point decimal stores the amount as a scaled integer. Render the default cast as text to see <mark>199.9900</mark> with four fractional digits.

```sql run Inspect the fee scale
SELECT CAST(CAST('199.99' AS DECIMAL)
       AS TEXT) AS baggage_fee
```

## DecimalText

An exchange-rate feed supplies more fractional digits than the fee column can hold. Preserve its exact decimal text, including the trailing zeros in <mark>1.08452100</mark>, for reconciliation.

```sql run Keep the quoted precision
SELECT CAST(CAST('1.08452100' AS DECIMAL_TEXT)
       AS TEXT) AS quoted_rate
```

## Enum

A **boarding phase** has a fixed list of labels. RedDB stores the zero-based variant index in one byte. Keep the list in the same order across writers.

In a scratch database, run these statements separately. `boarding` is the second label, so the browser returns <mark>enum(1)</mark>. Try inserting `late` to see the allowed choices.

```sql
CREATE TABLE demo_stages (
  stage ENUM('ready','boarding','closed')
);
INSERT INTO demo_stages (stage)
VALUES ('ready'), ('boarding');
SELECT stage FROM demo_stages
WHERE stage = 'boarding';
```

To filter, compare with the label, as in `WHERE stage = 'boarding'` or `WHERE stage IN ('ready','boarding')`. A label that isn't in the list is an error.

## Array

Read both **seat numbers** with one booking. The output <mark>[12, 14]</mark> keeps the selection order. Swap the numbers and compare. Use separate rows when seats need independent updates.

```sql run Check the seats on a booking
SELECT CAST(CAST([12, 14] AS ARRAY)
       AS TEXT) AS seats
```

## Vector

A search compares guides by their coordinates. In this toy model the first coordinate means gates and the second means buses. Keep the same dimensions and meaning for every query.

Run each statement in a scratch database. The closest guide to `[1,0]` is <mark>Gate map</mark>. Change the query to `[0,1]` to retrieve `Bus stops`.

```sql
CREATE VECTOR demo_guides DIM 2 METRIC cosine;
INSERT INTO demo_guides VECTOR (dense, content)
VALUES ([1,0], 'Gate map');
INSERT INTO demo_guides VECTOR (dense, content)
VALUES ([0,1], 'Bus stops');
VECTOR SEARCH demo_guides
SIMILAR TO [1,0] MODE EXACT LIMIT 1;
```

### A vector in a table

A table column can hold a vector next to other fields. `VECTOR(2)` accepts exactly two numbers and refuses any other length. Without a length, each row can have a different one. This query returns <mark>Gate map</mark>. To rank rows by similarity, use a vector collection as above.

```sql
CREATE TABLE demo_guide_rows (
  title TEXT, position VECTOR(2)
);
INSERT INTO demo_guide_rows (title, position)
VALUES ('Gate map', [1,0]), ('Bus stops', [0,1]);
SELECT title FROM demo_guide_rows
WHERE position = CAST([1,0] AS VECTOR);
```

## BigInt

An upstream export labels its ticket sequence `BIGINT`. The next ID after five billion is <mark>5000000001</mark>, beyond a 32-bit counter. RedDB gives `BIGINT` the same signed 64-bit range as `INTEGER`.

```sql run Advance a ticket sequence
SELECT CAST('5000000000' AS BIGINT) + 1
       AS next_ticket
```

## Example: Check-in desk

Run each statement separately in a scratch database. Notice how the same write preserves the flight number, accepts a negative adjustment and normalizes the receipt address.

```sql
CREATE TABLE demo_checkin (
  flight TEXT, adjustment INTEGER, boarded UINT,
  delay FLOAT, boarding BOOLEAN, receipt EMAIL,
  contact PHONE, software SEMVER
);
INSERT INTO demo_checkin (
  flight, adjustment, boarded, delay, boarding,
  receipt, contact, software
) VALUES (
  'TP007', -2, 12, 2.7, true,
  'Desk@EXAMPLE.ORG', '+1 202 555 0100', '1.10.3'
);
SELECT flight, adjustment, boarded, receipt
FROM demo_checkin;
```

## Password

A kiosk login needs to verify a candidate without returning the stored hash.
[Try both a matching and a rejected candidate](/types/secrets.md#password).

## Secret

An integration needs its token again to contact the provider.
[Store a test token and inspect its masked output](/types/secrets.md#secret).
