// Every call in these tables runs against the packaged engine in docs.test.mjs, and
// scripts/docs-coverage.test.mjs fails when the engine gains a function that is missing here.
// Entry: [call, what it does, result, other names]. Leave the result out when it changes per run.
// `from` replaces the table that the test reads.
export const demoFlights = `CREATE TABLE demo_flights (
  id INTEGER, origin TEXT, carrier TEXT,
  minutes INTEGER, delay FLOAT
);
INSERT INTO demo_flights
  (id, origin, carrier, minutes, delay)
VALUES (1, 'LIS', 'TP', 80, 2.5),
       (2, 'LIS', 'TP', 170, 0.0),
       (3, 'MAD', 'IB', 80, 7.5),
       (4, 'MAD', 'IB', 150, NULL);`

export const functionGroups = [
  {
    id: 'aggregates', title: 'Totals and averages', table: true,
    intro: `<p>An aggregate reads many rows and returns one value. Add <code>GROUP BY</code> to get one value per group. Run each statement in a scratch database. Lisbon has two flights that take <mark>250</mark> minutes together.</p>
<p>The results below use all four rows of this table. An aggregate skips <code>NULL</code>, so <code>COUNT(delay)</code> is lower than <code>COUNT(*)</code>. You can't put an aggregate inside another function call, such as <code>ROUND(AVG(minutes))</code>.</p>`,
    sql: `${demoFlights}
SELECT origin, COUNT(*) AS flights,
       SUM(minutes) AS total
FROM demo_flights GROUP BY origin
ORDER BY origin;`,
    functions: [
      ['COUNT(*)', 'Number of rows.', '4'],
      ['COUNT(delay)', 'Rows where the column has a value.', '3'],
      ['COUNT(DISTINCT origin)', 'Number of different values.', '2', ['COUNT_DISTINCT']],
      ['SUM(minutes)', 'Total.', '480'],
      ['SUM(DISTINCT minutes)', 'Total that counts each different value once.', '400', ['SUM_DISTINCT']],
      ['AVG(minutes)', 'Average.', '120'],
      ['MIN(minutes)', 'Lowest value.', '80'],
      ['MAX(minutes)', 'Highest value.', '170'],
      ['MEDIAN(minutes)', 'Middle value. With an even number of rows, the average of the middle two.', '115'],
      ['PERCENTILE(minutes, 0.9)', 'The value from the data at this position, from 0 to 1.', '170'],
      ['VARIANCE(minutes)', 'Population variance.', '1650'],
      ['STDDEV(minutes)', 'Population standard deviation, the square root of <code>VARIANCE</code>.', '40.620192023179804'],
      ["STRING_AGG(origin, '/')", 'Joins text with a separator.', 'LIS/LIS/MAD/MAD', ['GROUP_CONCAT']],
      ['ARRAY_AGG(minutes ORDER BY minutes)', 'Collects values into an array. Also accepts <code>DISTINCT</code>.', '[80, 80, 150, 170]'],
      ['FIRST(origin)', 'Value from the first row read.', 'LIS'],
      ['LAST(origin)', 'Value from the last row read.', 'MAD'],
    ],
  },
  {
    id: 'window-functions', title: 'Rankings and running totals', table: true, window: true,
    intro: `<p>A window function keeps every row and adds a value computed from its neighbors. <code>PARTITION BY</code> starts again for each group. Create <a href="#aggregates">the same table</a> and run this query. The running total for Lisbon ends at <mark>250</mark>.</p>
<p>The results below list the value for flights 1 to 4. <code>SUM</code>, <code>COUNT</code>, <code>AVG</code>, <code>MIN</code> and <code>MAX</code> also accept <code>OVER</code>. Other functions, such as <code>NTILE</code> and <code>FIRST_VALUE</code>, return an error there.</p>`,
    sql: `SELECT id, origin, minutes,
  SUM(minutes) OVER (
    PARTITION BY origin ORDER BY id
  ) AS running_total
FROM demo_flights ORDER BY id;`,
    functions: [
      ['ROW_NUMBER() OVER (ORDER BY minutes, id)', 'Position in the order, without ties.', '1, 4, 2, 3'],
      ['RANK() OVER (ORDER BY minutes)', 'Position in the order. Ties share a place and leave a gap after it.', '1, 4, 1, 3'],
      ['DENSE_RANK() OVER (ORDER BY minutes)', 'Position in the order. Ties share a place without a gap.', '1, 3, 1, 2'],
      ['LAG(minutes) OVER (ORDER BY id)', 'Value from the row before. Add an offset and a default, as in <code>LAG(minutes, 1, 0)</code>.', 'NULL, 80, 170, 80'],
      ['LEAD(minutes) OVER (ORDER BY id)', 'Value from the row after. Takes the same extra arguments as <code>LAG</code>.', '170, 80, 150, NULL'],
    ],
  },
  {
    id: 'choosing-values', title: 'Conversion and missing values',
    intro: '<p>A gate can be unknown until an hour before departure. <code>COALESCE</code> returns the first argument that has a value, here <mark>to be announced</mark>. Replace <code>NULL</code> with <code>\'B3\'</code> to print the gate.</p>',
    run: ['Print a gate that may be missing', "SELECT COALESCE(NULL, 'to be announced')\n       AS gate"],
    functions: [
      ["COALESCE(NULL, 'B3')", 'First argument that isn’t <code>NULL</code>.', 'B3'],
      ["NULLIF('n/a', 'n/a')", '<code>NULL</code> if both arguments are equal. Otherwise the first one.', 'NULL'],
      ['GREATEST(80, NULL, 150)', 'Highest argument. Skips <code>NULL</code>.', '150'],
      ['LEAST(80, NULL, 150)', 'Lowest argument. Skips <code>NULL</code>.', '80'],
      ["CASE WHEN 80 < 120 THEN 'short' ELSE 'long' END", 'Result of the first condition that is true.', 'short'],
      ["CAST('0012' AS INTEGER)", 'Converts to a <a href="{{page:types}}#type-names">column type</a>. A value that doesn’t fit is an error.', '12'],
    ],
  },
  {
    id: 'text', title: 'Text',
    intro: '<p>A route arrives as one string. <code>SPLIT_PART</code> counts pieces from 1 and returns the second stop, <mark>MAD</mark>. Use <code>-1</code> to read the last airport.</p><p>Positions start at 1 and lengths count characters, so <code>ã</code> counts as one. To join text, <code>CONCAT</code> skips <code>NULL</code>, but <code>\'TP\' || NULL</code> is <code>NULL</code>.</p>',
    run: ['Read the second stop of a route', "SELECT SPLIT_PART('LIS-MAD-FCO', '-', 2)\n       AS stop"],
    functions: [
      ["UPPER('lis')", 'Uppercase.', 'LIS'],
      ["LOWER('LIS')", 'Lowercase.', 'lis'],
      ["LENGTH('São Paulo')", 'Number of characters.', '9', ['CHAR_LENGTH', 'CHARACTER_LENGTH']],
      ["OCTET_LENGTH('São Paulo')", 'Number of bytes in UTF-8.', '10'],
      ["BIT_LENGTH('LIS')", 'Number of bits in UTF-8.', '24'],
      ["CONCAT('TP', NULL, '007')", 'Joins values and skips <code>NULL</code>.', 'TP007'],
      ["CONCAT_WS('-', 'LIS', NULL, 'FCO')", 'Joins values with a separator and skips <code>NULL</code>.', 'LIS-FCO'],
      ["LEFT('LIS-FCO', 3)", 'First characters. A negative count drops characters from the end.', 'LIS'],
      ["RIGHT('LIS-FCO', 3)", 'Last characters. A negative count drops characters from the start.', 'FCO'],
      ["SUBSTRING('LIS-FCO', 5, 3)", 'Part of the text, from a position and with an optional length.', 'FCO', ['SUBSTR']],
      ["SUBSTRING('Gate 12B', '[0-9]+')", 'First part that matches a regular expression.', '12'],
      ["SPLIT_PART('LIS-MAD-FCO', '-', -1)", 'One piece of separated text. A negative number counts from the end.', 'FCO'],
      ["POSITION('-' IN 'LIS-FCO')", 'Position of the first match, or 0.', '4'],
      ["STRPOS('LIS-FCO', '-')", 'The same as <code>POSITION</code>, with the text first.', '4'],
      ["STARTS_WITH('LIS-FCO', 'LIS')", 'Whether the text starts with a prefix.', 'true'],
      ["ENDS_WITH('LIS-FCO', 'FCO')", 'Whether the text ends with a suffix.', 'true'],
      ["CONTAINS('Lisbon airport', 'air')", 'Whether the text contains a part. Uppercase and lowercase differ.', 'true'],
      ["REGEXP_LIKE('TP007', '^[A-Z]{2}[0-9]+$')", 'Whether the text matches a regular expression.', 'true'],
      ["TRIM('--LIS--', '-')", 'Removes characters from both ends. Without a second argument, removes spaces.', 'LIS', ['BTRIM']],
      ["LTRIM('007', '0')", 'The same as <code>TRIM</code>, only at the start.', '7'],
      ["RTRIM('LIS--', '-')", 'The same as <code>TRIM</code>, only at the end.', 'LIS'],
      ["TRANSLATE('12.345,67', '.,', ',.')", 'Replaces single characters by their position in the two lists.', '12,345.67'],
      ["REVERSE('LIS')", 'Reverses the characters.', 'SIL'],
      ["ASCII('A')", 'Code of the first character.', '65'],
      ['CHR(65)', 'Character for a code.', 'A'],
      ["QUOTE_LITERAL('O''Hare')", 'Quotes text for use in SQL. Prefer query parameters for values from users.', "'O''Hare'"],
    ],
  },
  {
    id: 'numbers', title: 'Numbers',
    intro: '<p><code>ROUND</code> with one argument returns a whole number. To round a price to cents, multiply by 100 first and divide afterwards. The result is <mark>2.35</mark>. For amounts that must balance exactly, use <a href="{{page:types/locale}}#money"><code>MONEY</code></a>.</p><p>Angles are in radians. An input outside the valid range, such as <code>SQRT(-1)</code> or <code>LN(0)</code>, is an error.</p>',
    run: ['Round to two decimal places', 'SELECT ROUND(2.345 * 100) / 100 AS price'],
    functions: [
      ['ABS(-12)', 'Value without its sign.', '12'],
      ['ROUND(2.5)', 'Nearest whole number. Halves round away from zero.', '3'],
      ['FLOOR(-2.1)', 'Next lower whole number.', '-3'],
      ['CEIL(2.1)', 'Next higher whole number.', '3'],
      ['SQRT(144)', 'Square root.', '12'],
      ['POWER(2, 10)', 'First argument raised to the second.', '1024', ['POW']],
      ['EXP(0)', '<em>e</em> raised to a power.', '1'],
      ['LN(1)', 'Natural logarithm.', '0'],
      ['LOG(1000)', 'Logarithm with base 10.', '3', ['LOG10']],
      ['LOG(2, 8)', 'Logarithm with the base as the first argument.', '3'],
      ['PI()', 'The number π.', '3.141592653589793'],
      ['DEGREES(PI())', 'Radians to degrees.', '180'],
      ['RADIANS(180)', 'Degrees to radians.', '3.141592653589793'],
      ['SIN(RADIANS(90))', 'Sine.', '1'],
      ['COS(0)', 'Cosine.', '1'],
      ['TAN(0)', 'Tangent.', '0'],
      ['ROUND(COT(RADIANS(45)))', 'Cotangent, here rounded.', '1'],
      ['DEGREES(ASIN(1))', 'Inverse sine.', '90', ['ARCSIN']],
      ['DEGREES(ACOS(0))', 'Inverse cosine.', '90', ['ARCCOS']],
      ['DEGREES(ATAN(1))', 'Inverse tangent.', '45', ['ARCTAN']],
      ['DEGREES(ATAN2(1, 1))', 'Inverse tangent of <code>y / x</code> that keeps the quadrant.', '45'],
    ],
  },
  {
    id: 'dates', title: 'Dates and schedules',
    intro: '<p>A weekday report runs at 06:00. Ask <code>CRON_NEXT</code> for the first run after Saturday 13 January 2024. It skips the weekend and returns <mark>2024-01-15 06:00:00+00</mark>.</p><p>Results are in UTC. Cast a timestamp to <code>TEXT</code> to read it. <code>EXTRACT</code> supports only <code>EPOCH</code>, the seconds since 1970.</p>',
    run: ['Find the next weekday report', `SELECT CAST(CRON_NEXT(
  CRON('0 6 * * 1-5'),
  CAST('2024-01-13T00:00:00Z'
    AS TIMESTAMPTZ)
) AS TEXT) AS next_run`],
    functions: [
      ['NOW()', 'Current time in milliseconds.', undefined, ['CURRENT_TIMESTAMP']],
      ['CURRENT_DATE', 'Current date in UTC.'],
      ['CURRENT_TIME', 'Current time of day in UTC.'],
      ["CAST(DATE_TRUNC('month', CAST('2024-01-15' AS DATE)) AS TEXT)", 'Start of the <code>second</code>, <code>minute</code>, <code>hour</code>, <code>day</code>, <code>week</code>, <code>month</code>, <code>quarter</code> or <code>year</code>. A week starts on Monday.', '2024-01-01 00:00:00+00'],
      ["CAST(DATE_BIN(INTERVAL '15 minutes', CAST('2024-01-15T09:52:05Z' AS TIMESTAMPTZ), CAST('2024-01-01T00:00:00Z' AS TIMESTAMPTZ)) AS TEXT)", 'Start of an interval of any length, counted from the last argument.', '2024-01-15 09:45:00+00'],
      ["TIME_BUCKET('5m', CAST(1705312325 AS TIMESTAMP))", 'Start of an interval for <a href="{{page:collections/time-series}}">time series</a>. Returns nanoseconds since 1970.', '1705312200000000000'],
      ["EXTRACT(EPOCH FROM CAST('2024-01-15' AS DATE))", 'Seconds since 1970.', '1705276800'],
      ['CAST(MAKE_INTERVAL(secs => 90) AS TEXT)', 'Duration from a number of seconds.', '90000ms'],
      ["CRON('0 6 * * 1-5', 'Europe/Lisbon')", 'Schedule with five fields and an optional time zone.', '0 6 * * 1-5 [Europe/Lisbon]'],
      ["CAST(CRON_NEXT(CRON('0 6 * * *'), CAST('2024-01-15T09:00:00Z' AS TIMESTAMPTZ)) AS TEXT)", 'First run after a time.', '2024-01-16 06:00:00+00'],
      ["CRON_OVERLAPS(CRON('0 6 * * 1-5'), CAST('2024-01-13T00:00:00Z' AS TIMESTAMPTZ), CAST('2024-01-14T00:00:00Z' AS TIMESTAMPTZ))", 'Whether the schedule has a run between two times.', 'false'],
    ],
  },
  {
    id: 'json-and-arrays', title: 'JSON and arrays',
    intro: '<p>Read one field from an arrival guide. <code>JSON_EXTRACT_TEXT</code> returns <mark>B3</mark>. <code>JSON_EXTRACT</code> returns the same field as JSON, with its quotes. A path that doesn’t exist gives <code>NULL</code>.</p><p>On a <code>JSON</code> column you can also write the path directly, as in <code>WHERE guide.gate = \'B3\'</code>.</p>',
    run: ['Read a gate from JSON', `SELECT JSON_EXTRACT_TEXT(
  '{"stops":["A","B3"]}', '$.stops[1]'
) AS stop`],
    functions: [
      [`JSON_EXTRACT_TEXT('{"gate":"B3"}', '$.gate')`, 'Value at a path, as plain text.', 'B3'],
      [`JSON_EXTRACT('{"gate":"B3"}', '$.gate')`, 'Value at a path, as JSON.', '"B3"'],
      [`JSON_SET('{"gate":"B3"}', '$.gate', 'C1')`, 'Copy with a new value at a path. Adds a missing field.', '{"gate":"C1"}'],
      [`JSON_PARSE('{"gate":"B3"}')`, 'Text to JSON.', '{"gate":"B3"}'],
      [`JSON_VALID('{"gate":')`, 'Whether text is valid JSON.', 'false'],
      [`JSON_TYPEOF('["LIS"]')`, 'Kind of JSON value: <code>object</code>, <code>array</code>, <code>string</code>, <code>number</code>, <code>boolean</code> or <code>null</code>.', 'array'],
      [`JSONB_TYPEOF(CAST('{"gate":"B3"}' AS JSONB))`, 'Kind of a JSONB value. JSON null returns the text <code>null</code>. SQL NULL stays NULL.', 'object'],
      [`JSON_EXTRACT_PATH_TEXT('{"legs":[{"gate":"B3"}]}', 'legs', '0', 'gate')`, 'Read a nested value as text. Give each key or zero-based array index as a separate argument. Missing paths and JSON null return SQL NULL.', 'B3'],
      [`JSONB_EXTRACT_PATH_TEXT('{"stops":["LIS","MAD"]}', 'stops', '-1')`, 'Read a JSONB path as text. Negative indexes count from the end of an array.', 'MAD'],
      [`JSON_ARRAY_LENGTH('["LIS","MAD"]')`, 'Number of elements in a JSON array.', '2'],
      [`JSON_ARRAY('LIS', 2, true)`, 'JSON array from values.', '["LIS",2,true]'],
      [`JSON_OBJECT('gate', 'B3', 'stops', 2)`, 'JSON object from pairs of name and value.', '{"gate":"B3","stops":2}'],
      [`JSON_BUILD_ARRAY('LIS', 2, NULL)`, 'Build an array from SQL values. NULL becomes JSON null.', '["LIS",2,null]'],
      [`JSON_BUILD_OBJECT('gate', 'B3', 'stops', JSON_BUILD_ARRAY('LIS'))`, 'Build an object from key and value pairs. Each key must be a non-null scalar.', '{"gate":"B3","stops":["LIS"]}'],
      ['CARDINALITY([12, 14])', 'Number of elements in an <a href="{{page:types/primitives}}#array"><code>ARRAY</code></a>.', '2'],
      ['ARRAY_LENGTH([12, 14], 1)', 'The same, with the dimension as the second argument.', '2'],
    ],
  },
  {
    id: 'maps', title: 'Distances and areas',
    intro: '<p>The distance between Lisbon and Rome airports is <mark>1839</mark> kilometers. Write latitude first. Each point can be two numbers or a <a href="{{page:types/geo}}#geopoint"><code>GEOPOINT</code></a> column.</p><p>To search many points by distance or area, use <a href="{{page:collections/maps}}">spatial search</a>.</p>',
    run: ['Measure Lisbon to Rome', `SELECT ROUND(GEO_DISTANCE(
  38.781, -9.136, 41.8, 12.239
)) AS km`],
    functions: [
      ['ROUND(GEO_DISTANCE(38.781, -9.136, 41.8, 12.239))', 'Kilometers between two points on a sphere.', '1839', ['HAVERSINE']],
      ['ROUND(VINCENTY(38.781, -9.136, 41.8, 12.239))', 'Kilometers on the WGS 84 ellipsoid. More exact and slower.', '1843', ['GEO_DISTANCE_VINCENTY']],
      ['ROUND(GEO_BEARING(38.781, -9.136, 41.8, 12.239))', 'Direction at departure, in degrees clockwise from north.', '73'],
      ['GEO_MIDPOINT(38.781, -9.136, 41.8, 12.239)', 'Point halfway along the route.', '40.785481,1.309929'],
      ['GEO_WITHIN(position, POLYGON((38 -10), (39 -10), (39 -9), (38 -9)))', 'Whether a point is inside an area. Use it in <code>WHERE</code>. Each corner of <code>POLYGON</code> is latitude, a space and longitude.'],
      ['CAST(H3_INDEX(38.781, -9.136, 7) AS TEXT)', 'H3 cell for a latitude, a longitude and a resolution from 0 to 15.', '608992240550805503'],
      ["CAST(H3_CELL(CAST('38.781,-9.136' AS GEOPOINT), 7) AS TEXT)", 'The same for a <code>GEOPOINT</code>.', '608992240550805503'],
      ['CAST(H3_PARENT(H3_INDEX(38.781, -9.136, 7), 5) AS TEXT)', 'Larger cell that contains this one.', '599985041950375935'],
      ['CARDINALITY(H3_RING(H3_INDEX(38.781, -9.136, 7), 1))', 'Array with the cell and its neighbors up to a number of steps. This example counts them.', '7'],
      ['CARDINALITY(H3_TO_LATLNG(H3_INDEX(38.781, -9.136, 7)))', 'Array with the latitude and longitude of the center. This example counts them.', '2'],
    ],
  },
  {
    id: 'units', title: 'Money and temperature',
    intro: '<p>A sensor reports 20 °C and the monitor shows Fahrenheit. <code>TEMPERATURE_VALUE</code> converts the reading to <mark>68</mark>. Use <code>\'K\'</code> for kelvin.</p><p><code>MONEY(…)</code> and <code>TEMPERATURE(…)</code> return <code>NULL</code> for text they can’t read. Use <code>CAST</code> if you want an error.</p>',
    run: ['Convert a reading to Fahrenheit', "SELECT TEMPERATURE_VALUE(\n  TEMPERATURE('20 C'), 'F'\n) AS fahrenheit"],
    functions: [
      ["CAST(MONEY('10.99 BRL') AS TEXT)", 'Amount with its currency. Also accepts the currency and the amount as two arguments.', 'BRL 10.99'],
      ["MONEY_ASSET(MONEY('BRL 10.99'))", 'Currency or asset code.', 'BRL'],
      ["MONEY_MINOR(MONEY('BRL 10.99'))", 'Amount as a whole number of the smallest unit.', '1099'],
      ["MONEY_SCALE(MONEY('BRL 10.99'))", 'Number of decimal places.', '2'],
      ["CAST(TEMPERATURE('20 C') AS TEXT)", 'Reading with its unit, <code>C</code>, <code>F</code> or <code>K</code>.', '20 C'],
      ["TEMPERATURE_UNIT(TEMPERATURE('20 C'))", 'Unit of the reading.', 'C'],
      ["TEMPERATURE_VALUE(TEMPERATURE('20 C'), 'K')", 'Reading as a number in another unit.', '293.15'],
    ],
  },
  {
    id: 'ids-and-sessions', title: 'IDs, passwords and the current user',
    intro: '<p>A version 7 UUID starts with the time, so new IDs sort after older ones. Printed as text, each one has <mark>36</mark> characters. Use it as a column default to give every row an ID.</p><p>Keep the parentheses in <code>CURRENT_USER()</code>. Without them, the name counts as a column. The four session functions return <code>NULL</code> without a login or a tenant.</p>',
    run: ['Generate an ID', 'SELECT LENGTH(CAST(UUIDV7() AS TEXT))\n       AS characters'],
    functions: [
      ['UUIDV7()', 'New UUID that sorts by creation time.', undefined, ['UUID_V7']],
      ['GEN_RANDOM_UUID()', 'New random UUID, version 4.'],
      ["VERIFY_PASSWORD(pw, 'example-only')", 'Whether a candidate matches a <a href="{{page:types/secrets}}#password"><code>PASSWORD</code></a> column. The first argument must be the column.'],
      ['CURRENT_USER()', 'Name of the user who runs the query.', 'NULL', ['SESSION_USER']],
      ['CURRENT_ROLE()', 'Role of that user.', 'NULL'],
      ['CURRENT_TENANT()', 'Tenant of the session.', 'NULL'],
    ],
  },
  {
    id: 'estimates', title: 'Estimates for large tables', table: true,
    intro: `<p>An exact distinct count has to remember every value. These functions use a small, fixed amount of memory and return an estimate. On a table this small, the estimate is exact. With the <a href="#aggregates">four flights</a>, the query returns <mark>2</mark> airports.</p>
<p>To combine hours into days without reading the rows again, store a state per hour, merge the states and read the result. For a counter you update yourself, see <a href="{{page:collections/sketches}}">statistical sketches</a>.</p>`,
    sql: `SELECT APPROX_COUNT_DISTINCT(origin) AS airports
FROM demo_flights;`,
    functions: [
      ['APPROX_COUNT_DISTINCT(origin)', 'Estimated number of different values.', '2'],
      ['APPROX_PERCENTILE(minutes, 1)', 'Estimated percentile, from 0 to 1.', '170'],
      ['APPROX_TOP_K(carrier, 2)', 'Array with the most frequent values.'],
      ['HLL_STATE(origin)', 'State of a distinct count, to store in a <code>BLOB</code> column.'],
      ['HLL_COUNT(HLL_MERGE(state))', '<code>HLL_MERGE</code> combines stored states. <code>HLL_COUNT</code> reads the estimate.', '2', [],
        { from: '(SELECT carrier, HLL_STATE(origin) AS state FROM demo_flights GROUP BY carrier) AS states' }],
      ['TDIGEST_STATE(minutes)', 'State of a percentile, to store in a <code>BLOB</code> column.'],
      ['TDIGEST_QUANTILE(TDIGEST_MERGE(state), 0.5)', '<code>TDIGEST_MERGE</code> combines stored states. <code>TDIGEST_QUANTILE</code> reads a percentile.', '80', [],
        { from: '(SELECT carrier, TDIGEST_STATE(minutes) AS state FROM demo_flights GROUP BY carrier) AS states' }],
      ['HISTOGRAM_STATE(minutes, 100, 160)', 'Explicit-bucket histogram state, to store in a <code>BLOB</code> column.'],
      ['HISTOGRAM_QUANTILE(HISTOGRAM_MERGE(state), 0.5)', '<code>HISTOGRAM_MERGE</code> combines stored states. <code>HISTOGRAM_QUANTILE</code> estimates a percentile from the bucket bounds.', undefined, [],
        { from: '(SELECT carrier, HISTOGRAM_STATE(minutes, 100, 160) AS state FROM demo_flights GROUP BY carrier) AS states' }],
      ['HISTOGRAM_MEAN(HISTOGRAM_MERGE(state))', 'Average of the observations recorded in merged histogram states.', '120', [],
        { from: '(SELECT carrier, HISTOGRAM_STATE(minutes, 100, 160) AS state FROM demo_flights GROUP BY carrier) AS states' }],
      ['HISTOGRAM_COUNT(HISTOGRAM_MERGE(state))', 'Number of observations recorded in merged histogram states.', '4', [],
        { from: '(SELECT carrier, HISTOGRAM_STATE(minutes, 100, 160) AS state FROM demo_flights GROUP BY carrier) AS states' }],
    ],
  },
]

// The statements that prove the tables above, for the browser test and for a server.
export const functionSetup = [
  ...demoFlights.split(';').filter(part => part.trim()),
  'CREATE TABLE demo_logins (pw PASSWORD)',
  'CREATE TABLE demo_points (position GEOPOINT)',
]
export const functionChecks = functionGroups.flatMap(({ table, window, run, sql, intro, functions }) => [
  { query: run?.[1] ?? sql.split(';').filter(part => part.trim()).at(-1), includes: /<mark>(.*?)<\/mark>/.exec(intro)[1] },
  ...functions.map(([call, , expected, , options]) => ({
    call, expected,
    query: window ? `SELECT ${call} AS v, id FROM demo_flights ORDER BY id`
      : table ? `SELECT ${call} AS v FROM ${options?.from ?? 'demo_flights'}`
      : call.startsWith('GEO_WITHIN') ? `SELECT position FROM demo_points WHERE ${call}`
      : call.startsWith('VERIFY_PASSWORD') ? `SELECT ${call} AS v FROM demo_logins`
      : `SELECT ${call} AS v`,
  })),
])
