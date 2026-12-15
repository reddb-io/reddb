import type { IconGlyph } from "@reddb-io/design-system/base";
import { chartTimeIndex } from "./chart-time";
import { timeSeriesDatasets, timeSeriesSamples, type TimeSeriesDataset, type TimeSeriesPoint } from "../time-series";
import type { ChartPalette, ColorToken } from "./chart-color";
import type { ChartSeries } from "../chart";

export interface MonitorOptions {
  /** Choose a compact card, a numeric inspector or a full activity plot. */
  view: "sparkline" | "inspector" | "activity";
  /** Keep the title pinned and scroll the readings, or truncate them in place. Default scroll. */
  legendOverflow?: "scroll" | "truncate";
  /** Optional leading glyph. The chart title remains visible. */
  titleIcon?: IconGlyph;
  /** Replace visible series names by glyphs keyed by dataset id. Keep full labels for inspection. */
  icons?: Readonly<Record<string, IconGlyph>>;
  /** Replace the visible count label with this glyph. */
  countIcon?: IconGlyph;
  /** Shared unit printed once above the numeric axis or next to each card reading. */
  unit?: string;
  /** Count of units per timestamp. Gaps are not filled with adjacent observations. */
  counts?: readonly TimeSeriesPoint[];
  /** Name of a count, e.g. Devices. */
  countLabel?: string;
  /** Optional count layer. Separate reserves its own lane. */
  placement?: "overlay" | "separate" | "only" | "off";
  /** Latest number of unique timestamps to render, default 31 for cards. */
  window?: number;
  /** Show a local pause control. Supply fresh immutable data to resume. */
  showPause?: boolean;
  /** Print the inspected timestamp in the footer. */
  showTime?: boolean;
  /** Show elapsed seconds since the selected sample. Timestamps must be epoch milliseconds. */
  showAge?: boolean;
  /** Override the wall clock, e.g. for a replay. */
  now?: number;
  /** Optional translated pair for the pause and resume controls. */
  pauseLabels?: readonly [string, string];
}

/** Numeric scale for compact, nonnegative metrics. */
export function monitorScale(peak: number) {
  const target = Math.max(1, Number.isFinite(peak) ? peak / 7 : 1);
  const magnitude = 10 ** Math.floor(Math.log10(target));
  const step = ([1, 2, 3, 5].find(n => n * magnitude >= target) ?? 10) * magnitude;
  return { step, max: Math.max(3, Math.ceil(peak / step)) * step };
}

/** Unit cells hold their sample until the next one. Bound geometry by available pixels. */
export function squareColumns(samples: readonly { devices: number }[], pitch: number, repeat: number, stride = 1) {
  if (!samples.length || !(pitch > 0) || !Number.isFinite(pitch)) return [];
  const skip = Math.max(1, Math.floor(stride));
  const copies = Math.max(1, Math.min(512, Math.floor(repeat)));
  const cap = Math.min(2048, Math.floor(100_000 / (Math.floor((samples.length - 1) / skip) * copies + 1)));
  const side = pitch * 0.78;
  const paths = Array.from({ length: Math.min(cap, samples.reduce((max, p) => Math.max(max, p.devices), 0)) }, (_, i) =>
    "M" + -side / 2 + " " + -(i * pitch + side) + "h" + side + "v" + side + "h" + -side + "Z");
  return Array.from({ length: Math.floor((samples.length - 1) / skip) * copies + 1 }, (_, i) => {
    const count = samples[Math.floor(i / copies) * skip]!.devices;
    return { count, path: paths.slice(0, Math.max(0, count)).join("") };
  });
}

export function monitorFrame(data: readonly TimeSeriesDataset[] | readonly TimeSeriesPoint[], options: MonitorOptions, label: string, role: ChartSeries, palette?: ChartPalette, color?: ColorToken) {
  const counts = new Map((options.placement === "off" ? [] : options.counts ?? []).filter(p => Number.isFinite(+p.x) && Number.isSafeInteger(p.y) && p.y >= 0).map(p => [+p.x, p.y]));
  const lines = options.placement === "only" && counts.size ? [] : timeSeriesDatasets(data, label, role, palette);
  if (lines.length === 1 && data.length && !("data" in data[0]!)) {
    lines[0]!.paint = color ? "var(" + color + ")" : "var(--reddb-color-series-" + role + ")";
  }
  const limit = options.window ?? (options.view === "sparkline" ? 31 : Infinity);
  const samples = [...new Set([...timeSeriesSamples(lines).map(Number), ...counts.keys()])].sort((a,b) => a-b)
    .slice(-Math.max(1, Math.floor(limit)));
  const first = samples[0] ?? 0;
  const last = samples[samples.length - 1] ?? first;
  for (const t of counts.keys()) if (t < first) counts.delete(t);
  const datasets = lines.map(line => {
    const visible = line.data.filter(p => +p.x >= first);
    return { ...line, data: visible, samples: new Map(visible.map(p => [+p.x, p.y])) };
  });
  const values = datasets.flatMap(line => line.data.map(p => p.y));
  const low = values.reduce((min, n) => Math.min(min, n), 0);
  const high = values.reduce((max, n) => Math.max(max, n), 0);
  const scale = monitorScale(high);
  const domain: [number, number] = last === first ? [first - 1, first + 1] : [first, last];
  return { samples, domain, datasets, counts, low, scale };
}
export type MonitorFrame = ReturnType<typeof monitorFrame>;

/** Both adapters use the original timestamp for inspection, even on stepped curves. */
export function monitorGeometry(frame: MonitorFrame, options: MonitorOptions, width: number, height: number, bounds?: readonly [number, number]) {
  const { samples, counts, scale, domain } = frame;
  const card = options.view === "sparkline";
  const placement = counts.size ? options.placement ?? "overlay" : "off";
  const maxCount = samples.reduce((n, x) => Math.max(n, counts.get(x) ?? 0), 0);
  const target = Math.max(1, Math.min(7, height / (maxCount + 1)));
  const slots = Math.min(4096, Math.max(1, Math.ceil(width / target)));
  const pitch = Math.min(width / slots, height / Math.max(1, maxCount + 1));
  const separate = placement === "separate";
  const lane = separate ? Math.ceil((maxCount + 1) * pitch) : 0;
  const gap = 44;
  const y: [number, number] = bounds && bounds[1] > bounds[0] ? [bounds[0], bounds[1]] : [frame.low, scale.max];
  const intervals = Math.max(2, Math.min(7, Math.floor(height / 16), Math.round((y[1] - y[0]) / scale.step)));
  const ticks = Array.from({ length: intervals + 1 }, (_, i) => ({
    fraction: i / intervals, value: +(y[0] + (y[1] - y[0]) * i / intervals).toFixed(3),
  }));
  // Hold the latest observation at each pixel column, even for irregular sampling.
  let index = 0;
  const slotsData = placement === "off" ? [] : Array.from({ length: slots }, (_, i) => {
    const t = domain[0] + (domain[1] - domain[0]) * (i + 0.5) / slots;
    while (index + 1 < samples.length && (samples[index + 1]! <= t || i === slots - 1)) index++;
    return { devices: counts.get(samples[index]!) ?? 0, index };
  });
  const columns = squareColumns(slotsData, pitch, 1).map((column, i) => ({
    ...column, sample: slotsData[i]!.index, x: (i + 0.5) * width / slots,
  }));
  return { card, placement, separate, y, ticks, columns, lane, pitch, gap,
    total: height + (separate ? gap + lane : 0), domain };
}

export function monitorIndex(samples: number[], x: number | null) {
  return chartTimeIndex(samples, x, n => n);
}

export function monitorTime(timestamp: number | Date) {
  return new Date(+timestamp).toISOString().slice(11, 19);
}

export function monitorAge(now: number, timestamp: number) {
  return Math.max(0, Math.floor((now - timestamp) / 1000));
}

export function monitorRead(frame: MonitorFrame, timestamp: number, format: (value: number) => string) {
  return frame.datasets.map(line => {
    const value = line.samples.get(timestamp);
    return { id: line.id, label: line.label, paint: line.paint, dashed: line.dashed, value: value === undefined ? "—" : format(value) };
  });
}
