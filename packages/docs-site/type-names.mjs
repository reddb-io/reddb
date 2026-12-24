// Other names that CREATE TABLE and CAST accept, by the name used on the type pages.
// scripts/docs-coverage.test.mjs fails when the parser accepts a name that is missing here.
export const typeNames = {
  Integer: ['INT', 'INT4', 'INT2', 'SMALLINT', 'SERIAL', 'SERIAL4', 'SMALLSERIAL', 'SERIAL2'],
  BigInt: ['INT8', 'BIGINT_SIGNED', 'BIGSERIAL', 'SERIAL8'],
  UnsignedInteger: ['UINT', 'UNSIGNED', 'UNSIGNED INTEGER', 'UNSIGNED_INTEGER'],
  Float: ['FLOAT4', 'FLOAT8', 'REAL', 'DOUBLE', 'DOUBLE PRECISION'],
  Decimal: ['NUMERIC'],
  DecimalText: ['DECIMAL_TEXT'],
  Boolean: ['BOOL'],
  Text: ['STRING', 'VARCHAR', 'CHAR', 'CHARACTER', 'CHARACTER VARYING', 'BPCHAR'],
  Blob: ['BYTES', 'BYTEA'],
  Json: ['JSONB'],
  Timestamp: ['TIMESTAMP WITHOUT TIME ZONE'],
  TimestampMs: ['TIMESTAMPTZ', 'TIMESTAMP_MS', 'TIMESTAMP WITH TIME ZONE'],
  Time: ['TIMETZ', 'TIME WITH TIME ZONE', 'TIME WITHOUT TIME ZONE'],
  Duration: ['INTERVAL'],
  ColorAlpha: ['COLOR_ALPHA'],
  IpAddr: ['IP', 'INET'],
  GeoPoint: ['GEO_POINT'],
  AssetCode: ['ASSET', 'ASSET_CODE'],
}
