# Temporal Types

Types for dates, times, timestamps, and durations.

## Timestamp

A departure feed records whole **seconds since the Unix epoch** in eight bytes. Format this instant in UTC to see <mark>09:50:00</mark>. Add 60 to the input and watch the minute change.

```sql run Read a departure in UTC
SELECT CAST(CAST(1705312200 AS TIMESTAMP)
       AS TEXT) AS departure
```

## TimestampMs

A boarding scanner records milliseconds. Printing the eight-byte timestamp reveals <mark>09:50:00.125</mark> in UTC. Increase the input by one to advance a millisecond. Keep an event ID to break ties between simultaneous scans.

```sql run Read a scanner timestamp
SELECT CAST(CAST(1705312200125 AS TIMESTAMPMS)
       AS TEXT) AS scan
```

## Date

A **service day** stays on the same calendar date for every reader. The four-byte value counts days since the Unix epoch. Round-trip leap day to see <mark>2024-02-29</mark> without a time zone shift.

```sql run Check a leap-day ticket
SELECT CAST(CAST('2024-02-29' AS DATE)
       AS TEXT) AS service_day
```

## Time

Store the lounge opening time once in four bytes as milliseconds since midnight. The display shows <mark>10:30:00</mark> every day. Keep the airport time zone with the location to plan a specific visit.

```sql run Display the lounge opening time
SELECT CAST(CAST('10:30:00' AS TIME)
       AS TEXT) AS opens_at
```

## Duration

A **90-minute layover** can cross midnight. Convert minutes to an elapsed interval and inspect the eight-byte duration as text. Expect <mark>5400000ms</mark>. Change `90` to `45` to halve the interval.

```sql run Measure a layover
SELECT CAST(CAST(90 * 60000 AS DURATION)
       AS TEXT) AS layover
```

## Cron

The operations team needs a report at 06:00 every weekday. The last field `1-5` selects Monday through Friday. The result includes <mark>[UTC]</mark>, the default zone. Casting validates the schedule without starting a job.

```sql run Schedule a weekday report
SELECT CAST('0 6 * * 1-5' AS CRON)
       AS report_schedule
```

A schedule includes its time zone, so compare a `CRON` column with another schedule, as in `WHERE schedule = CRON('0 6 * * 1-5')`. Plain text without the zone doesn't match. To find the next run, use [`CRON_NEXT`](/query/scalar-functions.md#dates).

## Example: Event Log

```sql
CREATE TABLE audit_log (
  event_date Date NOT NULL,
  event_time Time NOT NULL,
  created_at TimestampMs NOT NULL,
  duration Duration
)
```
