# Temporal Types

Types for dates, times, timestamps, and durations.

## Timestamp

Unix timestamp in seconds since epoch (i64, 8 bytes).

A **departure instant** can be displayed in each airport’s time zone. Use seconds when that is all the source records.

```sql
CREATE TABLE events (occurred_at Timestamp NOT NULL)
```

```rust
Value::Timestamp(1705312200)  // 2024-01-15T10:30:00Z
```

## TimestampMs

Timestamp with millisecond precision (i64, 8 bytes).

For **boarding scans** in quick succession, keep an event ID as a tie breaker if two scans can share a millisecond.

```rust
Value::TimestampMs(1705312200000)  // 2024-01-15T10:30:00.000Z
```

## Date

Date only, stored as i32 days since Unix epoch (4 bytes). No time component.

A **service day** such as `2026-12-15` stays on the same calendar day for every reader. There is no midnight instant to shift between time zones.

```sql
CREATE TABLE logs (date Date NOT NULL)
```

```rust
Value::Date(19738)  // 2024-01-15
```

## Time

Time only, stored as u32 milliseconds since midnight (4 bytes). No date component.

Store a **daily opening time** once per lounge and keep its time zone with the location. Add a date when planning a specific visit.

```sql
CREATE TABLE schedules (start_time Time NOT NULL)
```

```rust
Value::Time(37800000)  // 10:30:00.000
```

## Duration

Duration in milliseconds (i64, 8 bytes).

A **90-minute layover** is 5,400,000 milliseconds. With an elapsed interval, crossing midnight requires no special case.

```sql
CREATE TABLE performance (response_time Duration)
```

```rust
Value::Duration(1500)  // 1.5 seconds
```

## Example: Event Log

```sql
CREATE TABLE audit_log (
  event_date Date NOT NULL,
  event_time Time NOT NULL,
  created_at TimestampMs NOT NULL,
  duration Duration
)
```
