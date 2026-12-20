// Portable geometry, layout, and formatting models for the 8 Wave 3 high-density
// and observability charts (SmallMultiples, PercentileFan, StateTimeline,
// HorizonChart, BulletChart, DumbbellChart, FunnelChart, FlameGraph).
// Shared 1:1 by Svelte 5 and React 19 adapters.

import { finiteDomain, formatCompactNumber, projectValue, type CompactUnit, type Domain } from "../viz-core";
import { resolveChartColor } from "./chart-color";

/** Keep the chart geometry and its interaction rows on one responsive pitch. */
export function chartRowSize(height: number): string {
  return `max(var(--reddb-spatial-target-min), ${Number.isFinite(height) ? height : 0}px)`;
}

/** Keep text on a legible surface even for a caller-supplied series color. */
export function chartLabelSurface(color: string): string {
  return `color-mix(in srgb, ${color} 28%, var(--reddb-color-elevation-raised-surface))`;
}

export function seriesColor(index: number): string {
  return `var(--reddb-color-series-${(index % 6) + 1})`;
}

export type SemanticTone = "neutral" | "info" | "success" | "warning" | "danger";

export function semanticColor(tone: SemanticTone = "neutral"): string {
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

/* ── 1. SmallMultiples ─────────────────────────────────────────────────── */

export interface SmallMultipleSeries {
  readonly id: string;
  readonly label: string;
  readonly subtitle?: string;
  readonly values: readonly number[];
  readonly labels?: readonly string[];
  readonly color?: string;
}

export interface SmallMultipleTileModel {
  readonly id: string;
  readonly label: string;
  readonly subtitle?: string;
  readonly color: string;
  readonly latest: number;
  readonly deltaPercent: number | null;
  readonly linePath: string;
  readonly areaPath: string;
  readonly points: readonly { x: number; y: number; value: number; label: string }[];
}

export function buildSmallMultiplesModel(
  series: readonly SmallMultipleSeries[],
  tileWidth = 180,
  tileHeight = 56,
  sharedScale = true,
): { tiles: SmallMultipleTileModel[]; sharedDomain: Domain } {
  const allVals = series.flatMap((s) => s.values);
  const sharedDomain = finiteDomain(allVals);
  const padX = 4;
  const padY = 6;
  const tiles = series.map((s, idx) => {
    const dom = sharedScale ? sharedDomain : finiteDomain(s.values);
    const n = s.values.length;
    const pts = s.values.map((v, i) => ({
      x: n <= 1 ? tileWidth / 2 : projectValue(i, { min: 0, max: n - 1 }, padX, tileWidth - padX),
      y: projectValue(v, dom, tileHeight - padY, padY),
      value: v,
      label: s.labels?.[i] ?? `#${i + 1}`,
    }));
    const linePath = pts.map((p, i) => `${i === 0 ? "M" : "L"}${p.x.toFixed(1)},${p.y.toFixed(1)}`).join(" ");
    const areaPath =
      pts.length >= 2
        ? `${linePath} L${pts[pts.length - 1]!.x.toFixed(1)},${(tileHeight - padY).toFixed(1)} L${pts[0]!.x.toFixed(1)},${(tileHeight - padY).toFixed(1)} Z`
        : "";
    const first = s.values[0] ?? 0;
    const latest = s.values[s.values.length - 1] ?? 0;
    const deltaPercent = Math.abs(first) > 1e-9 ? ((latest - first) / Math.abs(first)) * 100 : null;
    return {
      id: s.id,
      label: s.label,
      subtitle: s.subtitle,
      color: resolveChartColor(s.color, seriesColor(idx)),
      latest,
      deltaPercent,
      linePath,
      areaPath,
      points: pts,
    };
  });
  return { tiles, sharedDomain };
}

/* ── 2. PercentileFan ──────────────────────────────────────────────────── */

export interface PercentilePoint {
  readonly x: number;
  readonly label?: string;
  readonly p50: number;
  readonly p90: number;
  readonly p95: number;
  readonly p99: number;
}

export interface PercentileFanGeometry {
  readonly width: number;
  readonly height: number;
  readonly padLeft: number;
  readonly padRight: number;
  readonly padTop: number;
  readonly padBottom: number;
  readonly yDomain: Domain;
  readonly band99Path: string;
  readonly band95Path: string;
  readonly band90Path: string;
  readonly medianPath: string;
  readonly xs: readonly number[];
  readonly ys50: readonly number[];
  readonly ys99: readonly number[];
}

function buildBandPolygon(xs: readonly number[], upper: readonly number[], lower: readonly number[]): string {
  if (xs.length < 2) return "";
  const top = xs.map((x, i) => `${i === 0 ? "M" : "L"}${x.toFixed(1)},${upper[i]!.toFixed(1)}`).join(" ");
  const bot = xs
    .map((x, i) => ({ x, y: lower[i]! }))
    .reverse()
    .map((p) => `L${p.x.toFixed(1)},${p.y.toFixed(1)}`)
    .join(" ");
  return `${top} ${bot} Z`;
}

export function buildPercentileFanGeometry(
  data: readonly PercentilePoint[],
  width: number,
  height: number,
): PercentileFanGeometry {
  const padLeft = 58;
  const padRight = 14;
  const padTop = 14;
  const padBottom = 26;
  const vals = data.flatMap((d) => [d.p50, d.p90, d.p95, d.p99]);
  const rawDom = finiteDomain(vals);
  const yDomain: Domain = { min: Math.min(0, rawDom.min), max: rawDom.max * 1.08 || 1 };
  const xDom = finiteDomain(data.map((d) => d.x));
  const xs = data.map((d) => projectValue(d.x, xDom, padLeft, Math.max(padLeft + 1, width - padRight)));
  const yOf = (v: number) => projectValue(v, yDomain, Math.max(padTop + 1, height - padBottom), padTop);
  const ys50 = data.map((d) => yOf(d.p50));
  const ys90 = data.map((d) => yOf(d.p90));
  const ys95 = data.map((d) => yOf(d.p95));
  const ys99 = data.map((d) => yOf(d.p99));
  const yBase = data.map(() => yOf(yDomain.min));
  const medianPath = xs.map((x, i) => `${i === 0 ? "M" : "L"}${x.toFixed(1)},${ys50[i]!.toFixed(1)}`).join(" ");
  return {
    width,
    height,
    padLeft,
    padRight,
    padTop,
    padBottom,
    yDomain,
    band99Path: buildBandPolygon(xs, ys99, ys95),
    band95Path: buildBandPolygon(xs, ys95, ys90),
    band90Path: buildBandPolygon(xs, ys90, yBase),
    medianPath,
    xs,
    ys50,
    ys99,
  };
}

/* ── 3. StateTimeline ──────────────────────────────────────────────────── */

export interface StateTimelineSegment {
  readonly id?: string;
  readonly start: number;
  readonly end: number;
  readonly state: string;
  readonly tone?: SemanticTone;
  readonly color?: string;
  readonly detail?: string;
}

export interface StateTimelineRow {
  readonly id: string;
  readonly label: string;
  readonly segments: readonly StateTimelineSegment[];
}

const DANGER_STATES = ["unhealthy", "offline", "error", "fail", "down", "broken", "critical", "unavailable"];
const WARNING_STATES = ["degraded", "warn", "sync", "resync", "unstable"];
const SUCCESS_STATES = ["healthy", "leader", "online", "okay"];
const INFO_STATES = ["follower", "standby", "replica"];
const NEGATIONS = ["not", "no", "non", "without"];

type StateTone = "danger" | "warning" | "success" | "info" | "unknown";

const STATE_FILL: Record<StateTone, string> = {
  danger: "var(--reddb-color-feedback-danger-fill)",
  warning: "var(--reddb-color-feedback-warning-fill)",
  success: "var(--reddb-color-feedback-success-fill)",
  info: "var(--reddb-color-feedback-info-fill)",
  unknown: "var(--reddb-color-series-1)",
};

/**
 * Reads a state by whole words, so "unhealthy" is not "healthy" and "broken" is
 * not "ok". The native `state_tone` follows the same table.
 */
export function stateTone(state: string): StateTone {
  const words = state.toLowerCase().split(/[^\p{L}\p{N}]+/u).filter(Boolean);
  const says = (stems: readonly string[]) => words.some((word) => stems.some((stem) => word.startsWith(stem)));
  const good = says(SUCCESS_STATES) || words.includes("ok");
  if (words.some((word) => NEGATIONS.includes(word))) {
    return good && !says(DANGER_STATES) && !says(WARNING_STATES) ? "danger" : "unknown";
  }
  if (says(DANGER_STATES)) return "danger";
  if (says(WARNING_STATES)) return "warning";
  if (good) return "success";
  return says(INFO_STATES) ? "info" : "unknown";
}

export function stateSegmentColor(seg: StateTimelineSegment): string {
  if (seg.color) return resolveChartColor(seg.color, "var(--reddb-color-ink-muted)");
  if (seg.tone) return semanticColor(seg.tone);
  return STATE_FILL[stateTone(seg.state)];
}

export function stateTimelineDomain(rows: readonly StateTimelineRow[]): Domain {
  const xs = rows.flatMap((r) => r.segments.flatMap((s) => [s.start, s.end]));
  return finiteDomain(xs);
}

/* ── 4. HorizonChart ───────────────────────────────────────────────────── */

export interface HorizonSeries {
  readonly id: string;
  readonly label: string;
  readonly values: readonly number[];
  readonly labels?: readonly string[];
  readonly color?: string;
}

export function buildHorizonBandPaths(
  values: readonly number[],
  width: number,
  height: number,
  bands: number,
  maxVal: number,
): string[] {
  const n = values.length;
  if (n < 2 || bands <= 0 || maxVal <= 0) return [];
  const bandStep = maxVal / bands;
  const paths: string[] = [];
  for (let b = 0; b < bands; b++) {
    const low = b * bandStep;
    const cmds: string[] = [];
    for (let i = 0; i < n; i++) {
      const x = projectValue(i, { min: 0, max: n - 1 }, 0, width);
      const clamped = Math.max(0, Math.min(bandStep, (values[i] ?? 0) - low));
      const y = height - (clamped / bandStep) * height;
      cmds.push(`${i === 0 ? "M" : "L"}${x.toFixed(1)},${y.toFixed(1)}`);
    }
    cmds.push(`L${width.toFixed(1)},${height.toFixed(1)} L0,${height.toFixed(1)} Z`);
    paths.push(cmds.join(" "));
  }
  return paths;
}

/* ── 5. BulletChart ────────────────────────────────────────────────────── */

export interface BulletItem {
  readonly id: string;
  readonly label: string;
  readonly subtitle?: string;
  readonly value: number;
  readonly target: number;
  readonly max?: number;
  /** Qualitative threshold stops sorted ascending (e.g. `[60, 85, 100]`). */
  readonly ranges?: readonly [number, number, number];
  readonly unit?: CompactUnit;
  readonly color?: string;
}

export function bulletItemPercent(value: number, max: number): number {
  if (!Number.isFinite(max) || max <= 0) return 0;
  return Math.max(0, Math.min(100, (value / max) * 100));
}

/* ── 6. DumbbellChart ──────────────────────────────────────────────────── */

export interface DumbbellItem {
  readonly id: string;
  readonly label: string;
  readonly before: number;
  readonly after: number;
  readonly group?: string;
}

export function dumbbellDomain(items: readonly DumbbellItem[]): Domain {
  return finiteDomain(items.flatMap((i) => [i.before, i.after]));
}

/* ── 7. FunnelChart ────────────────────────────────────────────────────── */

export interface FunnelStage {
  readonly id: string;
  readonly label: string;
  readonly value: number;
  readonly color?: string;
}

export interface FunnelStageModel {
  readonly id: string;
  readonly label: string;
  readonly value: number;
  readonly color: string;
  /** The stage's true share of the first one. It may pass 1, and only the drawing is bounded. */
  readonly ratioOfTop: number;
  readonly stepConversion: number;
  readonly dropOffPercent: number;
}

export function buildFunnelModel(stages: readonly FunnelStage[]): FunnelStageModel[] {
  const top = stages[0]?.value ?? 0;
  return stages.map((stage, i) => {
    const prev = i === 0 ? stage.value : stages[i - 1]!.value;
    const stepConversion = i === 0 ? 100 : prev > 0 ? (stage.value / prev) * 100 : 0;
    return {
      id: stage.id,
      label: stage.label,
      value: stage.value,
      color: resolveChartColor(stage.color, seriesColor(i)),
      ratioOfTop: top > 0 ? stage.value / top : 0,
      stepConversion,
      dropOffPercent: prev > 0 ? Math.max(0, 100 - stepConversion) : 0,
    };
  });
}

export interface FunnelTrapezoid {
  readonly stage: FunnelStageModel;
  readonly y0: number;
  readonly y1: number;
  readonly midY: number;
  readonly topHalfWidth: number;
  readonly bottomHalfWidth: number;
  readonly midHalfWidth: number;
  readonly path: string;
  readonly valueText: string;
  readonly labelPlacement: "inside" | "outside";
  readonly labelX: number;
  readonly leaderStartX: number;
  readonly leaderEndX: number;
}

/**
 * Computes continuous connected trapezoid paths for a FunnelChart plus adaptive
 * inside/outside label placement so narrow stages (e.g. 6.6%) render their exact
 * value cleanly in the open space beside the funnel neck with zero truncation.
 */
export function buildFunnelTrapezoids(
  stages: readonly FunnelStageModel[],
  svgWidth: number,
  rowHeight: number,
  format: (value: number) => string,
): FunnelTrapezoid[] {
  const safeW = Math.max(80, svgWidth);
  const cx = safeW / 2;
  const maxHalfW = Math.max(24, (safeW - 12) / 2);
  // A stage too small to see keeps one pixel on each side of the centre.
  const halfWidth = (share: number) => Math.max(1, Math.max(0, Math.min(1, share)) * maxHalfW);

  return stages.map((stage, i) => {
    const y0 = i * rowHeight;
    const y1 = y0 + rowHeight;
    const midY = (y0 + y1) / 2;
    const nextStage = stages[i + 1];
    const topHalfWidth = halfWidth(stage.ratioOfTop);
    const bottomHalfWidth = nextStage ? halfWidth(nextStage.ratioOfTop) : Math.max(1, topHalfWidth * 0.82);
    const midHalfWidth = (topHalfWidth + bottomHalfWidth) / 2;

    const xTopL = cx - topHalfWidth;
    const xTopR = cx + topHalfWidth;
    const xBotR = cx + bottomHalfWidth;
    const xBotL = cx - bottomHalfWidth;

    const path = `M${xTopL.toFixed(1)},${y0.toFixed(1)} L${xTopR.toFixed(1)},${y0.toFixed(1)} L${xBotR.toFixed(1)},${y1.toFixed(1)} L${xBotL.toFixed(1)},${y1.toFixed(1)} Z`;

    const valueText = format(stage.value);
    const rawTextWidth = valueText.length * 7.2;
    const estimatedTextWidth = rawTextWidth + 16;
    const midWidth = midHalfWidth * 2;
    const labelPlacement: "inside" | "outside" = midWidth >= estimatedTextWidth ? "inside" : "outside";
    const idealLeaderStart = cx + midHalfWidth + 3;
    const idealLeaderEnd = cx + midHalfWidth + 12;
    const maxLabelStart = Math.max(idealLeaderStart + 4, safeW - rawTextWidth - 4);
    const labelX =
      labelPlacement === "inside" ? cx : Math.min(idealLeaderEnd + 4, maxLabelStart);
    const leaderStartX = idealLeaderStart;
    const leaderEndX = Math.max(leaderStartX + 2, labelX - 3);

    return {
      stage,
      y0,
      y1,
      midY,
      topHalfWidth,
      bottomHalfWidth,
      midHalfWidth,
      path,
      valueText,
      labelPlacement,
      labelX,
      leaderStartX,
      leaderEndX,
    };
  });
}

/* ── 8. FlameGraph ─────────────────────────────────────────────────────── */

export interface FlameNode {
  readonly id: string;
  readonly name: string;
  /** Total inclusive duration/bytes/samples of this frame (must be >= sum of children). */
  readonly value: number;
  /** Optional start offset within the root timeline (enables authentic async/wait gaps). */
  readonly start?: number;
  readonly category?: string;
  readonly children?: readonly FlameNode[];
}

export interface PositionedFlameFrame {
  readonly id: string;
  readonly name: string;
  readonly category?: string;
  readonly value: number;
  readonly selfValue: number;
  readonly selfRatio: number;
  readonly isWait: boolean;
  readonly depth: number;
  /** Normalized `[0..1]` start and width relative to the zoomed root frame. */
  readonly x0: number;
  readonly width: number;
  readonly startTime: number;
  readonly endTime: number;
  readonly percentOfRoot: number;
  readonly color: string;
  readonly node: FlameNode;
}

export interface FlameBreadcrumb {
  readonly id: string;
  readonly name: string;
  readonly value: number;
}

export interface FlameGraphLayout {
  readonly frames: readonly PositionedFlameFrame[];
  readonly maxDepth: number;
  readonly totalValue: number;
  readonly startTime: number;
  readonly rootTotal: number;
  readonly windowStartFrac: number;
  readonly windowWidthFrac: number;
  readonly breadcrumbs: readonly FlameBreadcrumb[];
  readonly ticks: readonly { frac: number; time: number }[];
}

export function findFlameNode(root: FlameNode, id: string | null): FlameNode {
  if (!id || root.id === id) return root;
  const stack: FlameNode[] = [...(root.children ?? [])];
  while (stack.length > 0) {
    const curr = stack.pop()!;
    if (curr.id === id) return curr;
    if (curr.children) stack.push(...curr.children);
  }
  return root;
}

function findFlamePath(root: FlameNode, targetId: string | null): FlameNode[] {
  if (!targetId || root.id === targetId) return [root];
  const path: FlameNode[] = [];
  function dfs(node: FlameNode): boolean {
    path.push(node);
    if (node.id === targetId) return true;
    for (const child of node.children ?? []) {
      if (dfs(child)) return true;
    }
    path.pop();
    return false;
  }
  return dfs(root) ? path : [root];
}

function computeAbsoluteStarts(node: FlameNode, parentStart: number, map: Map<string, number>): void {
  const start = node.start ?? parentStart;
  map.set(node.id, start);
  let cursor = start;
  for (const child of node.children ?? []) {
    const childStart = child.start ?? cursor;
    computeAbsoluteStarts(child, childStart, map);
    cursor = Math.max(cursor, childStart + child.value);
  }
}

export function layoutFlameGraph(
  root: FlameNode,
  zoomedId: string | null = null,
): FlameGraphLayout {
  const absStarts = new Map<string, number>();
  const rootStart = root.start ?? 0;
  computeAbsoluteStarts(root, rootStart, absStarts);
  const rootTotal = Math.max(1e-9, root.value);

  const path = findFlamePath(root, zoomedId);
  const focus = path[path.length - 1] ?? root;
  const focusStart = absStarts.get(focus.id) ?? rootStart;
  const totalValue = Math.max(1e-9, focus.value);
  const frames: PositionedFlameFrame[] = [];
  let maxDepth = 0;

  function resolveColor(node: FlameNode): { color: string; isWait: boolean } {
    const cat = (node.category ?? "").toLowerCase();
    if (cat === "wait" || cat === "idle" || cat === "lock") {
      return { color: "var(--reddb-color-ink-muted)", isWait: true };
    }
    if (cat === "gc") {
      return { color: "var(--reddb-color-feedback-warning-fill)", isWait: true };
    }
    if (cat === "io" || cat === "network") {
      return { color: "var(--reddb-color-feedback-info-fill)", isWait: true };
    }
    const key = node.category ?? node.name;
    let h = 0;
    for (let i = 0; i < key.length; i++) h = (h * 31 + key.charCodeAt(i)) | 0;
    return { color: seriesColor(Math.abs(h)), isWait: false };
  }

  function visit(node: FlameNode, depth: number) {
    maxDepth = Math.max(maxDepth, depth);
    const nodeStart = absStarts.get(node.id) ?? focusStart;
    const x0 = Math.max(0, Math.min(1, (nodeStart - focusStart) / totalValue));
    const width = Math.max(0, Math.min(1 - x0, node.value / totalValue));
    const childSum = (node.children ?? []).reduce((acc, c) => acc + c.value, 0);
    const selfValue = Math.max(0, node.value - childSum);
    const { color, isWait } = resolveColor(node);
    frames.push({
      id: node.id,
      name: node.name,
      category: node.category,
      value: node.value,
      selfValue,
      selfRatio: node.value > 0 ? selfValue / node.value : 0,
      isWait,
      depth,
      x0,
      width,
      startTime: nodeStart,
      endTime: nodeStart + node.value,
      percentOfRoot: (node.value / totalValue) * 100,
      color,
      node,
    });
    for (const child of node.children ?? []) {
      visit(child, depth + 1);
    }
  }

  visit(focus, 0);

  const ticks = [0, 0.25, 0.5, 0.75, 1].map((frac) => ({
    frac,
    time: focusStart + frac * totalValue,
  }));

  return {
    frames,
    maxDepth,
    totalValue,
    startTime: focusStart,
    rootTotal,
    windowStartFrac: Math.max(0, Math.min(1, (focusStart - rootStart) / rootTotal)),
    windowWidthFrac: Math.max(0.01, Math.min(1, totalValue / rootTotal)),
    breadcrumbs: path.map((n) => ({ id: n.id, name: n.name, value: n.value })),
    ticks,
  };
}

export { formatCompactNumber };
