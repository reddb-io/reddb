// Shared overlay geometry & Pin A -> Compare B helpers for TimeSeries (Svelte + React).
import {
  compareSeriesAtPin,
  projectValue,
  solveLabelCollisions,
  type Domain,
  type VizAnnotationTone,
  type VizEventAnnotation,
  type VizPinnedPoint,
  type VizReferenceLine,
  type VizThresholdBand,
} from "../viz-core";
import type { ResolvedTimeSeries, TimeSeriesDataset, TimeSeriesPoint } from "../time-series";
import type { VizSyncStore } from "./viz-sync";

/** A direct focus move within the same group keeps the inspected instant.
 * Transfer ownership so the new explorer also clears the cursor on exit. */
export function blurTimeExplorer(
  event: { currentTarget: EventTarget | null; relatedTarget: EventTarget | null },
  store: VizSyncStore | null | undefined,
  source: string,
) {
  if (!store) return;
  const { hoverSource, hoverX } = store.getSnapshot();
  if (hoverSource !== source || hoverX === null) return;
  const { currentTarget, relatedTarget } = event;
  const group = currentTarget instanceof Element && currentTarget.closest("[data-viz-sync-group]");
  if (group && relatedTarget instanceof Element && relatedTarget.matches("[data-chart-explorer]") &&
      relatedTarget.closest("[data-viz-sync-group]") === group) {
    const next = relatedTarget.getAttribute("data-chart-source");
    if (next !== null) {
      store.setHoverX(hoverX, next);
      return;
    }
  }
  store.setHoverX(null, source);
}

export interface PlotBox {
  readonly left: number;
  readonly right: number;
  readonly top: number;
  readonly bottom: number;
  readonly width: number;
  readonly height: number;
}

export function toneStroke(tone: VizAnnotationTone = "neutral"): string {
  switch (tone) {
    case "info":
      return "var(--reddb-color-feedback-info-fill)";
    case "success":
      return "var(--reddb-color-feedback-success-fill)";
    case "warning":
      return "var(--reddb-color-feedback-warning-fill)";
    case "danger":
      return "var(--reddb-color-feedback-danger-fill)";
    default:
      return "var(--reddb-color-ink-muted)";
  }
}

export function computePlotBox(
  width: number,
  height: number,
  padding: { left: number; right: number; top: number; bottom: number },
): PlotBox {
  const left = padding.left;
  const right = Math.max(left + 1, width - padding.right);
  const top = padding.top;
  const bottom = Math.max(top + 1, height - padding.bottom);
  return { left, right, top, bottom, width: right - left, height: bottom - top };
}

export function projectXToPlot(x: number, domain: readonly [number, number], box: PlotBox): number {
  return projectValue(x, { min: domain[0], max: domain[1] }, box.left, box.right);
}

export function projectYToPlot(y: number, yDomain: Domain, box: PlotBox): number {
  return projectValue(y, yDomain, box.bottom, box.top);
}

export function buildComparisonPath(
  points: readonly TimeSeriesPoint[] | undefined,
  xDomain: readonly [number, number],
  yDomain: Domain,
  box: PlotBox,
): string {
  if (!points || points.length < 2) return "";
  const cmds: string[] = [];
  for (let i = 0; i < points.length; i++) {
    const p = points[i]!;
    const px = projectXToPlot(+p.x, xDomain, box);
    const py = projectYToPlot(p.y, yDomain, box);
    if (!Number.isFinite(px) || !Number.isFinite(py)) continue;
    cmds.push(`${cmds.length === 0 ? "M" : "L"}${px.toFixed(1)},${py.toFixed(1)}`);
  }
  return cmds.join(" ");
}

export interface PositionedDirectLabel {
  readonly id: string;
  readonly label: string;
  readonly valueText: string;
  readonly color: string;
  readonly x: number;
  readonly y: number;
}

export function computeDirectLabels(
  datasets: readonly (TimeSeriesDataset & { paint: string })[],
  yDomain: Domain,
  box: PlotBox,
  format: (v: number) => string,
): PositionedDirectLabel[] {
  const raw: { id: string; label: string; valueText: string; color: string; rawY: number }[] = [];
  for (const ds of datasets) {
    const last = ds.data[ds.data.length - 1];
    if (!last || !Number.isFinite(last.y)) continue;
    raw.push({
      id: ds.id,
      label: ds.label,
      valueText: format(last.y),
      color: ds.paint,
      rawY: projectYToPlot(last.y, yDomain, box),
    });
  }
  if (raw.length === 0) return [];
  const resolved = solveLabelCollisions(
    raw.map((r) => r.rawY),
    15,
    box.top + 8,
    box.bottom - 8,
  );
  return raw.map((item, i) => ({
    id: item.id,
    label: item.label,
    valueText: item.valueText,
    color: item.color,
    x: box.right - 4,
    y: resolved[i]!,
  }));
}

export function formatPinDeltaDetail(
  pinned: VizPinnedPoint | null,
  currentX: number,
  samples: ReadonlyMap<number, number>,
  format: (v: number) => string,
): string | undefined {
  if (!pinned) return undefined;
  const d = compareSeriesAtPin(pinned, samples, currentX);
  if (!d) return undefined;
  if (Math.abs(d.deltaX) < 1e-6) return "Pinned A";
  const sign = d.deltaY > 0 ? "+" : "";
  const pct =
    d.percentChange !== null
      ? ` (${d.percentChange > 0 ? "+" : ""}${d.percentChange.toFixed(1)}%)`
      : "";
  return `vs A: ${sign}${format(d.deltaY)}${pct}`;
}

/** The fixed readout, slider and pointer tooltip all use the receiving series' units. */
export function timeSeriesReadings(
  datasets: readonly ResolvedTimeSeries[],
  sample: number | Date | undefined,
  pin: VizPinnedPoint | null,
  format: (value: number) => string,
) {
  return datasets.map(({ id, label, paint, samples }) => {
    const value = sample === undefined ? undefined : samples.get(+sample);
    return {
      id, label, color: paint,
      value: value === undefined ? "No sample" : format(value),
      detail: sample === undefined ? undefined : formatPinDeltaDetail(pin, +sample, samples, format),
    };
  });
}

export function timeSeriesAnnouncement(label: string, readings: ReturnType<typeof timeSeriesReadings>): string {
  return `${label}. ${readings.map(item =>
    `${item.label}: ${item.value}${item.detail ? ", " + item.detail : ""}`
  ).join(", ")}`;
}

export function findComparisonValue(
  points: readonly TimeSeriesPoint[] | undefined,
  targetX: number,
): number | undefined {
  if (!points || points.length === 0) return undefined;
  let best: TimeSeriesPoint | undefined;
  let bestDist = Infinity;
  for (const p of points) {
    const dist = Math.abs(+p.x - targetX);
    if (dist < bestDist) {
      bestDist = dist;
      best = p;
    }
  }
  return best?.y;
}

export type { VizEventAnnotation, VizReferenceLine, VizThresholdBand };
