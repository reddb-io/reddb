import type { NumberTickerFormat } from "./contracts/numberticker";

/** Every NumberTicker format, in the order the catalogue lists them. */
export const NUMBER_TICKER_FORMATS = ["count", "duration", "bytes"] as const satisfies readonly NumberTickerFormat[];

const GROUPED = new Intl.NumberFormat("en-US", { maximumFractionDigits: 0 });
const BYTE_UNITS = ["B", "KB", "MB", "GB", "TB"] as const;
const READING = new Intl.NumberFormat("en-US", { maximumFractionDigits: 20 });

/**
 * A Statistic's default visible reading, the same as GPUI's
 * `format_statistic_value`: a finite number with its digits grouped and its
 * decimals kept ("1,200", "99.97"), anything else as written.
 */
export function formatStatisticValue(value: number | string): string {
  return typeof value === "number" && Number.isFinite(value) ? READING.format(value) : String(value);
}

/**
 * Writes a NumberTicker's number, the same on every frame of a count and in
 * GPUI's `format_ticker_value`:
 * - `count`: rounded, digits grouped ("1,204");
 * - `duration`: milliseconds, whole below a second ("38 ms", "<1 ms"), then
 *   seconds to two places ("1.24 s");
 * - `bytes`: whole bytes below 1 KB ("813 B"), then 1024 steps, one decimal
 *   below ten ("1.5 KB") and whole from there ("12 MB").
 * A number that is not finite writes nothing.
 */
export function formatTickerValue(value: number, format: NumberTickerFormat = "count"): string {
  if (!Number.isFinite(value)) return "";
  if (format === "count") return GROUPED.format(Math.round(value) || 0);
  if (format === "duration") {
    if (value <= 0) return "0 ms";
    if (value < 1) return "<1 ms";
    const ms = Math.round(value);
    return ms < 1000 ? `${ms} ms` : `${(value / 1000).toFixed(2)} s`;
  }
  if (value <= 0) return "0 B";
  if (Math.round(value) < 1024) return `${Math.round(value)} B`;
  let size = value / 1024;
  let unit = 1;
  while (size >= 1023.5 && unit < BYTE_UNITS.length - 1) {
    size /= 1024;
    unit += 1;
  }
  return `${size < 9.95 ? size.toFixed(1) : Math.round(size)} ${BYTE_UNITS[unit]}`;
}
