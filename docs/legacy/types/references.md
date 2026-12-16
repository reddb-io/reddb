# Reference Types

Reference types create cross-entity links between different data models. They enable unified queries across tables, graphs, vectors, and documents.

> [!NOTE]
> A cast builds a reference. It does not create the target or verify that it exists.

## NodeRef

Several itineraries can share the airport node <mark>42</mark>. A change to the airport name then needs one edit. Use a snapshot if a ticket must retain the original name.

```sql run Point to a departure airport
SELECT CAST(42 AS NODEREF) AS departure_airport
```

## EdgeRef

Two flights share both endpoints. Attach a quote to edge <mark>101</mark> and a second quote to edge `102` to distinguish departures on the same route.

```sql run Identify a particular flight
SELECT CAST(101 AS EDGEREF) AS morning_leg,
       CAST(102 AS EDGEREF) AS evening_leg
```

## VectorRef

Several translations refer to the same guide embedding. The reference <mark>vector:guides:200</mark> identifies both its collection and its ID, so each translation can reuse the coordinates.

```sql run Reuse a guide embedding
SELECT CAST(CAST('guides:200' AS VECTORREF)
       AS TEXT) AS embedding
```

## RowRef

Row 7 can exist in both a seats table and a bookings table. The printed reference <mark>row:seats:7</mark> keeps the table name with the row ID. Change `seats` to `bookings` and compare.

```sql run Identify a seat assignment
SELECT CAST(CAST('seats:7' AS ROWREF)
       AS TEXT) AS assignment
```

## KeyRef

A planner reads the current retry limit from <mark>config:max_retries</mark>. Store that key when callers should see future changes. Copy the numeric limit into audit records that must keep the original setting.

```sql run Name a shared setting
SELECT CAST(CAST('config:max_retries' AS KEYREF)
       AS TEXT) AS retry_setting
```

## DocRef

Link many itineraries to one arrival guide. The `#` in <mark>guides#42</mark> separates the collection and document ID. Reading the latest instructions still requires a lookup.

```sql run Link to an arrival guide
SELECT CAST(CAST('guides#42' AS DOCREF)
       AS TEXT) AS arrival_guide
```

## TableRef

A report definition covers the entire <mark>flight_network</mark> collection. Its name is enough to identify the source. Use `RowRef` instead for a report about a single record.

```sql run Choose a report source
SELECT CAST('flight_network' AS TABLEREF)
       AS report_source
```

## PageRef

A storage diagnostic identifies physical page <mark>page:42</mark>. The query formats a diagnostic ID without reading a page. Use a logical reference for a booking that must survive relocation.

```sql run Format a storage diagnostic
SELECT CAST(CAST(42 AS PAGEREF) AS TEXT)
       AS storage_page
```

## Example: Cross-Model Linking

Store a row that references a graph node and a vector:

```sql
CREATE TABLE host_index (
  ip Text NOT NULL,
  graph_node NodeRef,
  embedding VectorRef,
  guide_ref DocRef
);
```

```sql
INSERT INTO host_index (ip, graph_node, embedding, guide_ref)
VALUES ('192.0.2.15', CAST(42 AS NODEREF),
        CAST('guides:200' AS VECTORREF), CAST('guides#42' AS DOCREF));
SELECT ip, graph_node, embedding, guide_ref FROM host_index;
```
