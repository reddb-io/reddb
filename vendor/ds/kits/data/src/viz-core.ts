// Renderer-agnostic Data Visualization & Graph core mirror (ADR 0065).
// Mirrors `native/viz-core` (Rust) 1:1 so Web (Svelte/React) and GPUI share
// identical domains, nice ticks, LTTB downsampling, graph layouts, quadtree
// hit-testing, viewport camera math, and motion policies.

export interface Domain {
  readonly min: number;
  readonly max: number;
}

export interface SamplePoint {
  readonly x: number;
  readonly y: number;
}

export interface HistogramBin {
  readonly x0: number;
  readonly x1: number;
  readonly count: number;
}

export interface Bounds {
  readonly minX: number;
  readonly minY: number;
  readonly maxX: number;
  readonly maxY: number;
}

export interface Viewport {
  readonly x: number;
  readonly y: number;
  readonly zoom: number;
}

export type VizMotionLevel = "calm" | "tactile" | "expressive" | "playful";

export interface VizMotionPolicy {
  readonly streamingInterpolation: boolean;
  readonly layoutMorphMs: number;
  readonly focusDimOpacity: number;
  readonly panInertia: boolean;
}

export type VizState = "ready" | "loading" | "empty" | "error" | "truncated";

export interface VizInteraction {
  readonly hoveredId: string | null;
  readonly selectedIds: readonly string[];
  readonly brushRange: readonly [number, number] | null;
  readonly viewport: Viewport;
}

export type GraphLayoutKind = "stress" | "radial" | "force";

export interface GraphNodeInput {
  readonly id: string;
  readonly label: string;
  readonly group: number;
  readonly radius: number;
}

export interface GraphEdgeInput {
  readonly id: string;
  readonly source: string;
  readonly target: string;
  readonly weight: number;
}

export interface PositionedNode extends GraphNodeInput {
  readonly x: number;
  readonly y: number;
  readonly degree: number;
}

export interface SceneEdge extends GraphEdgeInput {
  readonly sourceIndex: number;
  readonly targetIndex: number;
}

export interface SceneGraph {
  readonly layout: GraphLayoutKind;
  readonly nodes: readonly PositionedNode[];
  readonly edges: readonly SceneEdge[];
  readonly bounds: Bounds;
}

export interface FocusedGraphState {
  readonly activeNode: string | null;
  readonly highlightedNodes: ReadonlySet<string>;
  readonly highlightedEdges: ReadonlySet<string>;
}

export const MIN_ZOOM = 0.1;
export const MAX_ZOOM = 12.0;

export function vizMotionPolicy(level: VizMotionLevel, reducedMotion = false): VizMotionPolicy {
  switch (reducedMotion ? "calm" : level) {
    case "calm":
      return {
        streamingInterpolation: false,
        layoutMorphMs: 0,
        focusDimOpacity: 0.35,
        panInertia: false,
      };
    case "tactile":
      return {
        streamingInterpolation: false,
        layoutMorphMs: 180,
        focusDimOpacity: 0.25,
        panInertia: true,
      };
    case "expressive":
      return {
        streamingInterpolation: true,
        layoutMorphMs: 260,
        focusDimOpacity: 0.2,
        panInertia: true,
      };
    case "playful":
      return {
        streamingInterpolation: true,
        layoutMorphMs: 320,
        focusDimOpacity: 0.18,
        panInertia: true,
      };
  }
}

export function finiteDomain(values: readonly number[], explicit?: Domain): Domain {
  if (explicit && Number.isFinite(explicit.min) && Number.isFinite(explicit.max) && explicit.min < explicit.max) {
    return explicit;
  }
  let low = Infinity;
  let high = -Infinity;
  for (const v of values) {
    if (Number.isFinite(v)) {
      if (v < low) low = v;
      if (v > high) high = v;
    }
  }
  if (!Number.isFinite(low) || !Number.isFinite(high)) return { min: 0, max: 1 };
  if (Math.abs(high - low) < Number.EPSILON) {
    const pad = Math.max(Math.abs(low) * 0.1, 1);
    return { min: low - pad, max: high + pad };
  }
  return { min: low, max: high };
}

export function projectValue(value: number, domain: Domain, rangeStart: number, rangeEnd: number): number {
  const span = domain.max - domain.min;
  if (!Number.isFinite(span) || span === 0) return rangeStart;
  return rangeStart + ((value - domain.min) / span) * (rangeEnd - rangeStart);
}

export function niceTicks(domain: Domain, targetCount = 5): number[] {
  const span = domain.max - domain.min;
  const count = Math.max(2, targetCount);
  const rawStep = span / count;
  if (!Number.isFinite(rawStep) || rawStep <= 0) return [domain.min, domain.max];
  const mag = Math.pow(10, Math.floor(Math.log10(rawStep)));
  const norm = rawStep / mag;
  const niceStep =
    norm <= 1.5 ? 1 * mag : norm <= 3 ? 2 * mag : norm <= 7 ? 5 * mag : 10 * mag;
  const start = Math.floor(domain.min / niceStep) * niceStep;
  const end = Math.ceil(domain.max / niceStep) * niceStep;
  const out: number[] = [];
  for (let current = start, guard = 0; current <= end + niceStep * 0.5 && guard < 128; current += niceStep, guard++) {
    out.push(Math.abs(current) < niceStep * 1e-9 ? 0 : current);
  }
  return out;
}

export function histogramBins(values: readonly number[], binCount: number): HistogramBin[] {
  const finite = values.filter(Number.isFinite);
  if (finite.length === 0) return [];
  const bins = Math.max(1, Math.floor(binCount));
  const dom = finiteDomain(finite);
  const width = (dom.max - dom.min) / bins;
  const counts = new Array<number>(bins).fill(0);
  for (const v of finite) {
    const idx = Math.max(0, Math.min(bins - 1, Math.floor((v - dom.min) / width)));
    counts[idx]! += 1;
  }
  return counts.map((count, i) => ({
    x0: dom.min + i * width,
    x1: i + 1 === bins ? dom.max : dom.min + (i + 1) * width,
    count,
  }));
}

/** Largest-Triangle-Three-Buckets (LTTB) downsampling — matches `native/viz-core/src/downsample.rs`. */
export function lttbDownsample(data: readonly SamplePoint[], threshold: number): SamplePoint[] {
  const n = data.length;
  if (threshold <= 0) return [];
  if (n <= threshold || threshold <= 2) {
    if (threshold === 1 && n >= 1) return [data[0]!];
    if (threshold === 2 && n >= 2) return [data[0]!, data[n - 1]!];
    return [...data];
  }

  const sampled: SamplePoint[] = [data[0]!];
  const bucketSize = (n - 2) / (threshold - 2);
  let aIndex = 0;

  for (let i = 0; i < threshold - 2; i++) {
    const rangeStart = Math.floor(i * bucketSize) + 1;
    const rangeEnd = Math.min(Math.floor((i + 1) * bucketSize) + 1, n - 1);
    const nextStart = rangeEnd;
    const nextEnd = Math.min(Math.floor((i + 2) * bucketSize) + 1, n);

    let avgX = 0;
    let avgY = 0;
    const nextLen = Math.max(1, nextEnd - nextStart);
    for (let j = nextStart; j < nextEnd; j++) {
      avgX += data[j]!.x;
      avgY += data[j]!.y;
    }
    avgX /= nextLen;
    avgY /= nextLen;

    const pointA = data[aIndex]!;
    let maxArea = -1;
    let bestIndex = rangeStart;
    for (let j = rangeStart; j < rangeEnd; j++) {
      const p = data[j]!;
      const area =
        Math.abs((pointA.x - avgX) * (p.y - pointA.y) - (pointA.x - p.x) * (avgY - pointA.y)) * 0.5;
      if (area > maxArea) {
        maxArea = area;
        bestIndex = j;
      }
    }
    sampled.push(data[bestIndex]!);
    aIndex = bestIndex;
  }

  sampled.push(data[n - 1]!);
  return sampled;
}

export function worldToScreen(vp: Viewport, wx: number, wy: number): [number, number] {
  return [wx * vp.zoom + vp.x, wy * vp.zoom + vp.y];
}

export function screenToWorld(vp: Viewport, sx: number, sy: number): [number, number] {
  const z = Math.max(vp.zoom, MIN_ZOOM);
  return [(sx - vp.x) / z, (sy - vp.y) / z];
}

export function fitBounds(bounds: Bounds, stageW: number, stageH: number, padding = 32): Viewport {
  const availW = Math.max(1, stageW - padding * 2);
  const availH = Math.max(1, stageH - padding * 2);
  const bw = Math.max(1, bounds.maxX - bounds.minX);
  const bh = Math.max(1, bounds.maxY - bounds.minY);
  const zoom = Math.max(MIN_ZOOM, Math.min(MAX_ZOOM, Math.min(availW / bw, availH / bh)));
  const cx = (bounds.minX + bounds.maxX) * 0.5;
  const cy = (bounds.minY + bounds.maxY) * 0.5;
  return { x: stageW * 0.5 - cx * zoom, y: stageH * 0.5 - cy * zoom, zoom };
}

export function zoomAtPoint(vp: Viewport, factor: number, anchorX: number, anchorY: number): Viewport {
  const nextZoom = Math.max(MIN_ZOOM, Math.min(MAX_ZOOM, vp.zoom * factor));
  const [wx, wy] = screenToWorld(vp, anchorX, anchorY);
  return { x: anchorX - wx * nextZoom, y: anchorY - wy * nextZoom, zoom: nextZoom };
}

/** Deterministic 2D graph layout matching `native/viz-core/src/graph.rs` 1:1. */
export function computeGraphLayout(
  nodesIn: readonly GraphNodeInput[],
  edgesIn: readonly GraphEdgeInput[],
  layout: GraphLayoutKind = "stress",
  iterations = 48,
): SceneGraph {
  const n = nodesIn.length;
  const indexById = new Map<string, number>();
  nodesIn.forEach((node, i) => indexById.set(node.id, i));

  const degrees = new Array<number>(n).fill(0);
  const edges: SceneEdge[] = [];
  for (const edge of edgesIn) {
    const si = indexById.get(edge.source);
    const ti = indexById.get(edge.target);
    if (si !== undefined && ti !== undefined && si !== ti) {
      degrees[si]! += 1;
      degrees[ti]! += 1;
      edges.push({
        ...edge,
        sourceIndex: si,
        targetIndex: ti,
        weight: Math.max(0.25, edge.weight),
      });
    }
  }

  if (n === 0) {
    return {
      layout,
      nodes: [],
      edges,
      bounds: { minX: -100, minY: -100, maxX: 100, maxY: 100 },
    };
  }

  const xs = new Array<number>(n).fill(0);
  const ys = new Array<number>(n).fill(0);

  if (layout === "radial") {
    const maxDeg = Math.max(1, ...degrees);
    for (let i = 0; i < n; i++) {
      const ring = 1 - (degrees[i]! / maxDeg) * 0.72;
      const r = 60 + ring * (140 + Math.sqrt(n) * 24);
      const angle = Math.PI * 2 * (i / n) + nodesIn[i]!.group * 0.12;
      xs[i] = r * Math.cos(angle);
      ys[i] = r * Math.sin(angle);
    }
  } else {
    const golden = 2.399963229728653;
    for (let i = 0; i < n; i++) {
      const r = 34 * Math.sqrt(i + 1);
      const theta = i * golden + nodesIn[i]!.group * 0.35;
      xs[i] = r * Math.cos(theta);
      ys[i] = r * Math.sin(theta);
    }
    const iters = Math.max(1, Math.min(120, Math.floor(iterations)));
    const kRepel = layout === "force" ? 4800 : 2600;
    const kSpring = layout === "force" ? 0.035 : 0.06;
    const idealLen = layout === "force" ? 110 : 88;
    const dx = new Array<number>(n).fill(0);
    const dy = new Array<number>(n).fill(0);

    for (let step = 0; step < iters; step++) {
      dx.fill(0);
      dy.fill(0);
      const cooling = 1 - (step / (iters + 1)) * 0.7;

      for (let i = 0; i < n; i++) {
        for (let j = i + 1; j < n; j++) {
          const vx = xs[i]! - xs[j]!;
          const vy = ys[i]! - ys[j]!;
          const distSq = Math.max(16, vx * vx + vy * vy);
          const dist = Math.sqrt(distSq);
          const sameGroup = nodesIn[i]!.group === nodesIn[j]!.group;
          const force = (kRepel * (sameGroup ? 0.72 : 1.15)) / distSq;
          const fx = (vx / dist) * force;
          const fy = (vy / dist) * force;
          dx[i]! += fx;
          dy[i]! += fy;
          dx[j]! -= fx;
          dy[j]! -= fy;
        }
      }

      for (const edge of edges) {
        const i = edge.sourceIndex;
        const j = edge.targetIndex;
        const vx = xs[j]! - xs[i]!;
        const vy = ys[j]! - ys[i]!;
        const dist = Math.max(1, Math.sqrt(vx * vx + vy * vy));
        const target = idealLen / Math.max(0.6, Math.min(2, Math.sqrt(edge.weight)));
        const force = (dist - target) * kSpring;
        const fx = (vx / dist) * force;
        const fy = (vy / dist) * force;
        dx[i]! += fx;
        dy[i]! += fy;
        dx[j]! -= fx;
        dy[j]! -= fy;
      }

      for (let i = 0; i < n; i++) {
        dx[i]! -= xs[i]! * 0.012;
        dy[i]! -= ys[i]! * 0.012;
        const stepLen = Math.sqrt(dx[i]! * dx[i]! + dy[i]! * dy[i]!);
        const cap = 24 * cooling;
        if (stepLen > cap && stepLen > 0) {
          dx[i] = (dx[i]! / stepLen) * cap;
          dy[i] = (dy[i]! / stepLen) * cap;
        }
        xs[i]! += dx[i]!;
        ys[i]! += dy[i]!;
      }
    }
  }

  let minX = Infinity;
  let minY = Infinity;
  let maxX = -Infinity;
  let maxY = -Infinity;
  const nodes: PositionedNode[] = nodesIn.map((node, i) => {
    const r = Math.max(4, node.radius);
    const x = xs[i]!;
    const y = ys[i]!;
    minX = Math.min(minX, x - r);
    minY = Math.min(minY, y - r);
    maxX = Math.max(maxX, x + r);
    maxY = Math.max(maxY, y + r);
    return { ...node, radius: r, x, y, degree: degrees[i]! };
  });

  return { layout, nodes, edges, bounds: { minX, minY, maxX, maxY } };
}

export function focusNeighborhood(scene: SceneGraph, focusId: string | null): FocusedGraphState {
  if (!focusId) {
    return { activeNode: null, highlightedNodes: new Set(), highlightedEdges: new Set() };
  }
  const highlightedNodes = new Set<string>([focusId]);
  const highlightedEdges = new Set<string>();
  for (const edge of scene.edges) {
    if (edge.source === focusId || edge.target === focusId) {
      highlightedEdges.add(edge.id);
      highlightedNodes.add(edge.source);
      highlightedNodes.add(edge.target);
    }
  }
  return { activeNode: focusId, highlightedNodes, highlightedEdges };
}

interface QuadEntry {
  idx: number;
  x: number;
  y: number;
  r: number;
}

/** Spatial quadtree for O(log N) hit-testing matching `native/viz-core/src/graph.rs`. */
export class Quadtree {
  private readonly bounds: Bounds;
  private readonly capacity: number;
  private entries: QuadEntry[] = [];
  private children: [Quadtree, Quadtree, Quadtree, Quadtree] | null = null;

  static build(scene: SceneGraph): Quadtree {
    const pad = 32;
    const tree = new Quadtree(
      {
        minX: scene.bounds.minX - pad,
        minY: scene.bounds.minY - pad,
        maxX: scene.bounds.maxX + pad,
        maxY: scene.bounds.maxY + pad,
      },
      8,
    );
    scene.nodes.forEach((node, i) => tree.insert(i, node.x, node.y, node.radius, 0));
    return tree;
  }

  private constructor(bounds: Bounds, capacity: number) {
    this.bounds = bounds;
    this.capacity = capacity;
  }

  private contains(x: number, y: number): boolean {
    return (
      x >= this.bounds.minX &&
      x <= this.bounds.maxX &&
      y >= this.bounds.minY &&
      y <= this.bounds.maxY
    );
  }

  private insert(idx: number, x: number, y: number, r: number, depth: number): void {
    if (!this.contains(x, y)) return;
    if (!this.children && (this.entries.length < this.capacity || depth >= 10)) {
      this.entries.push({ idx, x, y, r });
      return;
    }
    if (!this.children) {
      const cx = (this.bounds.minX + this.bounds.maxX) * 0.5;
      const cy = (this.bounds.minY + this.bounds.maxY) * 0.5;
      const b = this.bounds;
      this.children = [
        new Quadtree({ minX: b.minX, minY: b.minY, maxX: cx, maxY: cy }, this.capacity),
        new Quadtree({ minX: cx, minY: b.minY, maxX: b.maxX, maxY: cy }, this.capacity),
        new Quadtree({ minX: b.minX, minY: cy, maxX: cx, maxY: b.maxY }, this.capacity),
        new Quadtree({ minX: cx, minY: cy, maxX: b.maxX, maxY: b.maxY }, this.capacity),
      ];
      const existing = this.entries;
      this.entries = [];
      for (const e of existing) this.insertChild(e.idx, e.x, e.y, e.r, depth + 1);
    }
    this.insertChild(idx, x, y, r, depth + 1);
  }

  private insertChild(idx: number, x: number, y: number, r: number, depth: number): void {
    if (!this.children) return;
    for (const child of this.children) {
      if (child.contains(x, y)) {
        child.insert(idx, x, y, r, depth);
        return;
      }
    }
  }

  hitTest(wx: number, wy: number, tolerance = 6): number | null {
    const best = { idx: -1, dist: Infinity };
    this.search(wx, wy, Math.max(0, tolerance), best);
    return best.idx >= 0 ? best.idx : null;
  }

  private search(wx: number, wy: number, pad: number, best: { idx: number; dist: number }): void {
    const margin = pad + 64;
    if (
      wx < this.bounds.minX - margin ||
      wx > this.bounds.maxX + margin ||
      wy < this.bounds.minY - margin ||
      wy > this.bounds.maxY + margin
    ) {
      return;
    }
    for (const e of this.entries) {
      const d = Math.hypot(wx - e.x, wy - e.y);
      if (d <= e.r + pad && d < best.dist) {
        best.idx = e.idx;
        best.dist = d;
      }
    }
    if (this.children) {
      for (const child of this.children) child.search(wx, wy, pad, best);
    }
  }
}

/* ── Wave 1 & 2 Analytics, Density, Annotations, Streaming & Downsampling ── */

export type VizScaleMode = "linear" | "log" | "normalized";
export type VizDensityTier = "tiny" | "compact" | "comfortable" | "spacious";
export type VizLegendPlacement = "hidden" | "inline-header" | "bottom";
export type VizAnnotationTone = "neutral" | "info" | "success" | "warning" | "danger";
export type CompactUnit = "number" | "bytes" | "duration-ms" | "percent";

export interface VizDensityProfile {
  readonly showAxes: boolean;
  readonly showGrid: boolean;
  readonly showStatsFooter: boolean;
  readonly legend: VizLegendPlacement;
  readonly maxTicks: number;
}

export function vizDensityProfile(tier: VizDensityTier): VizDensityProfile {
  switch (tier) {
    case "tiny":
      return { showAxes: false, showGrid: false, showStatsFooter: false, legend: "hidden", maxTicks: 2 };
    case "compact":
      return { showAxes: true, showGrid: true, showStatsFooter: false, legend: "inline-header", maxTicks: 4 };
    case "comfortable":
      return { showAxes: true, showGrid: true, showStatsFooter: true, legend: "bottom", maxTicks: 5 };
    case "spacious":
      return { showAxes: true, showGrid: true, showStatsFooter: true, legend: "bottom", maxTicks: 7 };
  }
}

export interface VizReferenceLine {
  readonly id: string;
  readonly value: number;
  readonly label: string;
  readonly tone?: VizAnnotationTone;
  readonly dashed?: boolean;
}

export interface VizThresholdBand {
  readonly id: string;
  readonly from: number;
  readonly to: number;
  readonly label?: string;
  readonly tone?: VizAnnotationTone;
}

export interface VizEventAnnotation {
  readonly id: string;
  readonly x: number;
  readonly label: string;
  readonly tone?: VizAnnotationTone;
}

export interface VizPinnedPoint {
  readonly x: number;
  readonly y: number;
  readonly label: string;
  readonly seriesId?: string;
}

export interface VizComparisonDelta {
  readonly deltaY: number;
  readonly percentChange: number | null;
  readonly deltaX: number;
}

export function computeComparisonDelta(a: VizPinnedPoint, bX: number, bY: number): VizComparisonDelta {
  const deltaY = bY - a.y;
  const percentChange = Math.abs(a.y) > 1e-9 ? (deltaY / Math.abs(a.y)) * 100 : null;
  return { deltaY, percentChange, deltaX: bX - a.x };
}

/** A shared pin identifies an instant. Both readings must come from the receiving series. */
export function compareSeriesAtPin(
  pin: VizPinnedPoint,
  samples: ReadonlyMap<number, number>,
  currentX: number,
): VizComparisonDelta | null {
  const y = samples.get(pin.x);
  const currentY = samples.get(currentX);
  if (y === undefined || currentY === undefined || !Number.isFinite(y) || !Number.isFinite(currentY)) return null;
  return computeComparisonDelta({ ...pin, y }, currentX, currentY);
}

export interface MinMaxAvgBucket {
  readonly x: number;
  readonly x0: number;
  readonly x1: number;
  readonly min: number;
  readonly max: number;
  readonly avg: number;
  readonly count: number;
}

/** Min-Max-Avg bucket downsampling — mirrors `native/viz-core/src/downsample.rs`. */
export function downsampleMinMaxAvg(data: readonly SamplePoint[], buckets: number): MinMaxAvgBucket[] {
  const n = data.length;
  if (n === 0 || buckets <= 0) return [];
  if (n <= buckets) {
    return data.map((p) => ({ x: p.x, x0: p.x, x1: p.x, min: p.y, max: p.y, avg: p.y, count: 1 }));
  }
  const out: MinMaxAvgBucket[] = [];
  const step = n / buckets;
  for (let i = 0; i < buckets; i++) {
    const start = Math.floor(i * step);
    const end = Math.max(start + 1, Math.min(n, Math.floor((i + 1) * step)));
    let minY = Infinity;
    let maxY = -Infinity;
    let sumY = 0;
    let count = 0;
    for (let j = start; j < end; j++) {
      const y = data[j]!.y;
      if (Number.isFinite(y)) {
        if (y < minY) minY = y;
        if (y > maxY) maxY = y;
        sumY += y;
        count++;
      }
    }
    if (count === 0) continue;
    const x0 = data[start]!.x;
    const x1 = data[end - 1]!.x;
    out.push({ x: (x0 + x1) * 0.5, x0, x1, min: minY, max: maxY, avg: sumY / count, count });
  }
  return out;
}

/** Resolves vertical overlaps for direct end-of-line series labels within `[minY, maxY]`. */
export function solveLabelCollisions(
  targets: readonly number[],
  minGap: number,
  minY: number,
  maxY: number,
): number[] {
  if (targets.length === 0) return [];
  const gap = Math.max(1, minGap);
  const order = targets.map((y, idx) => ({ idx, y })).sort((a, b) => a.y - b.y);
  const ys = order.map((item) => Math.max(minY, Math.min(maxY, item.y)));
  for (let i = 1; i < ys.length; i++) {
    if (ys[i]! - ys[i - 1]! < gap) ys[i] = ys[i - 1]! + gap;
  }
  const last = ys[ys.length - 1]!;
  if (last > maxY) {
    const overflow = last - maxY;
    for (let i = 0; i < ys.length; i++) ys[i] = ys[i]! - overflow;
    for (let i = ys.length - 1; i >= 1; i--) {
      if (ys[i]! - ys[i - 1]! < gap) ys[i - 1] = ys[i]! - gap;
    }
  }
  const result = new Array<number>(targets.length).fill(minY);
  order.forEach((item, i) => {
    result[item.idx] = Math.max(minY, Math.min(maxY, ys[i]!));
  });
  return result;
}

/** Compact tabular number formatting (SI, IEC bytes, duration ms, percent). */
export function formatCompactNumber(value: number, unit: CompactUnit = "number"): string {
  if (!Number.isFinite(value)) return "—";
  switch (unit) {
    case "percent":
      return `${value.toFixed(1)}%`;
    case "duration-ms": {
      const abs = Math.abs(value);
      if (abs < 1) return `${Math.round(value * 1000)}µs`;
      if (abs < 1000) return `${value.toFixed(1)}ms`;
      if (abs < 60_000) return `${(value / 1000).toFixed(2)}s`;
      return `${(value / 60_000).toFixed(1)}m`;
    }
    case "bytes": {
      const units = ["B", "KiB", "MiB", "GiB", "TiB"] as const;
      let v = value;
      let idx = 0;
      while (Math.abs(v) >= 1024 && idx + 1 < units.length) {
        v /= 1024;
        idx++;
      }
      return idx === 0 ? `${Math.round(v)} B` : `${v.toFixed(1)} ${units[idx]}`;
    }
    case "number": {
      const abs = Math.abs(value);
      if (abs >= 1_000_000_000) return `${(value / 1_000_000_000).toFixed(2)}B`;
      if (abs >= 1_000_000) return `${(value / 1_000_000).toFixed(2)}M`;
      if (abs >= 1_000) return `${(value / 1_000).toFixed(1)}k`;
      return Math.abs(value - Math.round(value)) < 1e-6 ? `${Math.round(value)}` : value.toFixed(2);
    }
  }
}

/** Smooth Y-axis stabilizer for live streaming charts — mirrors `native/viz-core/src/stream.rs`. */
export interface YAxisHysteresis {
  update(observed: Domain): Domain;
  reset(): void;
}

export function createYAxisHysteresis(
  options: { headroomRatio?: number; decayRate?: number; floor?: number } = {},
): YAxisHysteresis {
  const headroom = Math.max(0, Math.min(0.5, options.headroomRatio ?? 0.1));
  const decay = Math.max(0, Math.min(1, options.decayRate ?? 0.08));
  const floor = options.floor;
  let current: Domain | null = null;
  return {
    update(observed: Domain): Domain {
      const span = Math.max(Math.abs(observed.max - observed.min), 1e-6);
      const pad = span * headroom;
      const targetMin =
        floor !== undefined ? Math.max(Math.min(floor, observed.min), Math.min(floor, observed.min - pad)) : observed.min - pad;
      const targetMax = observed.max + pad;
      if (!current) {
        current = { min: targetMin, max: targetMax };
        return current;
      }
      const min = observed.min < current.min ? targetMin : current.min + (targetMin - current.min) * decay;
      const max = observed.max > current.max ? targetMax : current.max + (targetMax - current.max) * decay;
      current = { min: Math.min(min, observed.min), max: Math.max(max, observed.max) };
      return current;
    },
    reset() {
      current = null;
    },
  };
}

/** Transforms a numeric value according to analytical scale mode (`linear`, `log`, `normalized`). */
export function transformScaleValue(value: number, mode: VizScaleMode, baseline?: number): number {
  if (!Number.isFinite(value)) return value;
  if (mode === "log") {
    const sign = value < 0 ? -1 : 1;
    return sign * Math.log10(1 + Math.abs(value));
  }
  if (mode === "normalized") {
    const base = baseline !== undefined && Math.abs(baseline) > 1e-9 ? baseline : 1;
    return ((value - base) / Math.abs(base)) * 100;
  }
  return value;
}

/** Computes concise summary statistics (`min`, `avg`, `p95`, `max`) for VizFrame footers. */
export interface VizSummaryStats {
  readonly min: number;
  readonly avg: number;
  readonly p95: number;
  readonly max: number;
  readonly count: number;
}

export function computeSummaryStats(values: readonly number[]): VizSummaryStats | null {
  const finite = values.filter(Number.isFinite).sort((a, b) => a - b);
  if (finite.length === 0) return null;
  let sum = 0;
  for (const v of finite) sum += v;
  const p95Idx = Math.min(finite.length - 1, Math.floor(0.95 * (finite.length - 1)));
  return {
    min: finite[0]!,
    avg: sum / finite.length,
    p95: finite[p95Idx]!,
    max: finite[finite.length - 1]!,
    count: finite.length,
  };
}
