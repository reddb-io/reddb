// Shared math, types, and threshold helpers for high-density wallboard
// dashboards (`GaugeChart`, `DashboardGrid`, `DashboardToolbar`).

import { formatCompactNumber, type CompactUnit } from "../viz-core";
import { resolveChartColor, type ColorToken } from "./chart-color";

export interface DashboardFacetOption {
  readonly id: string;
  readonly label: string;
  readonly count?: number;
}

export interface DashboardFacet {
  readonly id: string;
  readonly label: string;
  readonly options: readonly DashboardFacetOption[];
}

export interface GaugeGeometry {
  /** The value's true position in the range. It may leave 0 to 1; `fraction` is the part drawn. */
  readonly share: number;
  readonly fraction: number;
  readonly clampedValue: number;
  readonly tone: "success" | "warning" | "danger";
  readonly fillColor: string;
  readonly trackPath: string;
  readonly warningTrackPath: string;
  readonly dangerTrackPath: string;
  readonly valuePath: string;
  readonly targetPoint: { x: number; y: number } | null;
  readonly formattedValue: string;
}

const START_ANGLE_DEG = -185;
const SWEEP_DEG = 190;

function polarToCartesian(cx: number, cy: number, r: number, angleDeg: number): { x: number; y: number } {
  const rad = (angleDeg * Math.PI) / 180;
  return { x: cx + r * Math.cos(rad), y: cy + r * Math.sin(rad) };
}

function describeArc(cx: number, cy: number, r: number, startDeg: number, endDeg: number): string {
  const delta = Math.max(0.01, endDeg - startDeg);
  const start = polarToCartesian(cx, cy, r, startDeg);
  const end = polarToCartesian(cx, cy, r, startDeg + delta);
  const largeArc = delta > 180 ? 1 : 0;
  return `M ${start.x.toFixed(2)} ${start.y.toFixed(2)} A ${r.toFixed(2)} ${r.toFixed(2)} 0 ${largeArc} 1 ${end.x.toFixed(2)} ${end.y.toFixed(2)}`;
}

/**
 * Computes wide 200-degree speedometer SVG arc paths (including subtle warning
 * and danger threshold track bands), semantic tone, and optional target tick
 * coordinates for a full-bleed wallboard gauge (`viewBox="0 0 160 88"`).
 */
export function computeGaugeGeometry(
  value: number,
  min = 0,
  max = 100,
  warningAt = 70,
  dangerAt = 88,
  target?: number,
  unit: CompactUnit = "percent",
  cx = 80,
  cy = 68,
  radius = 56,
  color?: ColorToken,
): GaugeGeometry {
  const safeSpan = Math.max(1e-9, max - min);
  const clampedValue = Number.isFinite(value) ? Math.max(min, Math.min(max, value)) : min;
  const fraction = Math.max(0, Math.min(1, (clampedValue - min) / safeSpan));
  const share = Number.isFinite(value) ? (value - min) / safeSpan : 0;

  let tone: "success" | "warning" | "danger" = "success";
  let semanticColor = "var(--reddb-color-feedback-success-fill)";
  // The arc stops at the range; the tone and the readout follow the value.
  if (value >= dangerAt) {
    tone = "danger";
    semanticColor = "var(--reddb-color-feedback-danger-fill)";
  } else if (value >= warningAt) {
    tone = "warning";
    semanticColor = "var(--reddb-color-feedback-warning-fill)";
  }
  const fillColor = resolveChartColor(color, semanticColor);

  const endDeg = START_ANGLE_DEG + SWEEP_DEG;
  const valueEndDeg = START_ANGLE_DEG + Math.max(0.01, fraction) * SWEEP_DEG;

  const warnFrac = Math.max(0, Math.min(1, (warningAt - min) / safeSpan));
  const dangerFrac = Math.max(warnFrac, Math.min(1, (dangerAt - min) / safeSpan));
  const warnStartDeg = START_ANGLE_DEG + warnFrac * SWEEP_DEG;
  const dangerStartDeg = START_ANGLE_DEG + dangerFrac * SWEEP_DEG;

  let targetPoint: { x: number; y: number } | null = null;
  if (target !== undefined && Number.isFinite(target)) {
    const tFrac = Math.max(0, Math.min(1, (target - min) / safeSpan));
    targetPoint = polarToCartesian(cx, cy, radius, START_ANGLE_DEG + tFrac * SWEEP_DEG);
  }

  return {
    share,
    fraction,
    clampedValue,
    tone,
    fillColor,
    trackPath: describeArc(cx, cy, radius, START_ANGLE_DEG, endDeg),
    warningTrackPath:
      dangerFrac - warnFrac > 0.01 ? describeArc(cx, cy, radius, warnStartDeg, dangerStartDeg) : "",
    dangerTrackPath:
      1 - dangerFrac > 0.01 ? describeArc(cx, cy, radius, dangerStartDeg, endDeg) : "",
    valuePath: fraction <= 0.001 ? "" : describeArc(cx, cy, radius, START_ANGLE_DEG, valueEndDeg),
    targetPoint,
    formattedValue: formatCompactNumber(value, unit),
  };
}
