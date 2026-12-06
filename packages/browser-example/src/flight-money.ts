// RedDB normalizes MONEY: EUR 12.00 can arrive as 12 units at scale zero.
export function euroCents(value: unknown): number {
  if (!value || typeof value !== 'object' || !('asset_code' in value) || value.asset_code !== 'EUR'
    || !('minor_units' in value) || typeof value.minor_units !== 'number' || !Number.isSafeInteger(value.minor_units)
    || !('scale' in value) || typeof value.scale !== 'number' || ![0, 1, 2].includes(value.scale)) {
    throw new Error('The fare lab expects a EUR MONEY value with cent precision.')
  }
  const cents = value.minor_units * 10 ** (2 - value.scale)
  if (!Number.isSafeInteger(cents)) throw new Error('Fare exceeds the safe euro-cent range.')
  return cents
}
