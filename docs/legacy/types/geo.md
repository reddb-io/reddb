# Geo Types

Types for geographic coordinates and locations.

## Latitude

Airports south of the equator have a negative latitude. The Rio sample keeps the minus sign in <mark>-22.81</mark>. Latitude uses four bytes at a resolution of one millionth of a degree. Try `91` to exceed the latitude range of -90 to 90.

```sql run Locate a southern airport
SELECT CAST(-22.81 AS LATITUDE) AS rio_lat
```

## Longitude

A route crosses the **date line** from 179 degrees east to 179 degrees west. The second longitude is <mark>-179</mark>. The short crossing spans two degrees. A direct subtraction would suggest 358. Longitude uses four bytes in millionths of a degree, from -180 to 180.

```sql run Inspect a date-line crossing
SELECT CAST(179 AS LONGITUDE) AS east,
       CAST(-179 AS LONGITUDE) AS west
```

## GeoPoint

Read a map pin as one eight-byte pair. Lisbon returns <mark>38.781000,-9.136000</mark>. The first number is latitude. Swap the inputs to see how a valid pair can still put a pin in the wrong place.

```sql run Place a pin at Lisbon airport
SELECT CAST('38.781,-9.136' AS GEOPOINT)
       AS lisbon
```

## Recognized point shapes

Spatial search and H3 indexes recognize these point values:

| Shape | Example | Coordinate order |
|:------|:--------|:-----------------|
| `GEOPOINT` table value | `'40.689247,-74.044502'` | latitude, longitude |
| JSON object | `{"lat": 40.689247, "lon": -74.044502}` | latitude, longitude |
| JSON object aliases | `{"latitude": 40.689247, "longitude": -74.044502}` | latitude, longitude |
| GeoJSON `Point` | `{"type":"Point","coordinates":[-74.044502,40.689247]}` | longitude, latitude |

Other GeoJSON forms such as `Polygon` and `LineString`, malformed
`coordinates` arrays, non-numeric coordinates, and out-of-range coordinates are
not recognized as points.

## Example: Location Tracking

```sql
CREATE TABLE offices (
  name Text NOT NULL,
  city Text,
  position GeoPoint NOT NULL,
  country Country2
)
```

```bash
curl -X POST http://127.0.0.1:5000/collections/offices/rows \
  -H 'content-type: application/json' \
  -d '{
    "fields": {
      "name": "HQ",
      "city": "New York",
      "position": {"lat": 40.689247, "lon": -74.044502},
      "country": "US"
    }
  }'
```
