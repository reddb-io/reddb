// Framework-agnostic linked multi-chart synchronization store (ADR 0065).
// Coordinates synced crosshairs, brush-to-zoom time ranges, legend series focus,
// categorical cross-filtering, Pin A -> Compare B anchors, and analytical scale mode
// across any number of sibling charts inside a VizSyncGroup (Svelte, React, and GPUI).

import { normalizedBrush } from "./chart-time";
import type { VizPinnedPoint, VizScaleMode } from "../viz-core";

export interface VizSyncSnapshot {
  /** Shared inspection X value (timestamp ms or numeric index) across linked charts. */
  readonly hoverX: number | null;
  /** Optional identifier of the chart currently driving the crosshair. */
  readonly hoverSource: string | null;
  /** Shared brush-to-zoom range `[startX, endX]`, or `null` for full range. */
  readonly brushRange: readonly [number, number] | null;
  /** Globally focused series id (e.g. hovered in any legend). */
  readonly focusedSeries: string | null;
  /** Globally selected category/slice/bar for cross-filtering sibling charts. */
  readonly selectedCategory: string | null;
  /** Pinned comparison anchor `A` for delta readouts (`B - A`, `%`). */
  readonly pinnedPoint: VizPinnedPoint | null;
  /** Shared analytical scale mode (`linear`, `log`, `normalized`). */
  readonly scaleMode: VizScaleMode;
}

export interface VizSyncStore {
  getSnapshot(): VizSyncSnapshot;
  subscribe(listener: (snapshot: VizSyncSnapshot) => void): () => void;
  setHoverX(x: number | null, source?: string | null): void;
  setBrushRange(range: readonly [number, number] | null): void;
  setFocusedSeries(seriesId: string | null): void;
  toggleCategory(category: string | null): void;
  setPinnedPoint(point: VizPinnedPoint | null): void;
  togglePinnedPoint(point: VizPinnedPoint): void;
  setScaleMode(mode: VizScaleMode): void;
  resetAll(): void;
}

/** Apply an absolute filter (toolbar, node or clear) without toggling a repeated selection off. */
export function setVizCategory(store: VizSyncStore, category: string | null): void {
  if (store.getSnapshot().selectedCategory !== category) store.toggleCategory(category);
}

const DEFAULT_SNAPSHOT: VizSyncSnapshot = Object.freeze({
  hoverX: null,
  hoverSource: null,
  brushRange: null,
  focusedSeries: null,
  selectedCategory: null,
  pinnedPoint: null,
  scaleMode: "linear",
});

export function createVizSyncStore(initial: Partial<VizSyncSnapshot> = {}): VizSyncStore {
  const initialScale = initial.scaleMode ?? DEFAULT_SNAPSHOT.scaleMode;
  const hoverX = Number.isFinite(initial.hoverX) ? initial.hoverX! : null;
  let state: VizSyncSnapshot = Object.freeze({
    ...DEFAULT_SNAPSHOT, ...initial, scaleMode: initialScale,
    hoverX, hoverSource: hoverX === null ? null : initial.hoverSource ?? null,
    brushRange: initial.brushRange ? normalizedBrush(initial.brushRange) : null,
    pinnedPoint: initial.pinnedPoint ? Object.freeze({ ...initial.pinnedPoint }) : null,
  });
  const listeners = new Set<(snapshot: VizSyncSnapshot) => void>();

  function emit(next: Partial<VizSyncSnapshot>) {
    const merged: VizSyncSnapshot = Object.freeze({ ...state, ...next });
    if (
      merged.hoverX === state.hoverX &&
      merged.hoverSource === state.hoverSource &&
      merged.focusedSeries === state.focusedSeries &&
      merged.selectedCategory === state.selectedCategory &&
      merged.scaleMode === state.scaleMode &&
      merged.brushRange === state.brushRange &&
      merged.pinnedPoint === state.pinnedPoint
    ) {
      return;
    }
    state = merged;
    for (const listener of [...listeners]) {
      if (listeners.has(listener)) listener(state);
    }
  }

  return {
    getSnapshot: () => state,
    subscribe(listener) {
      listeners.add(listener);
      listener(state);
      return () => {
        listeners.delete(listener);
      };
    },
    setHoverX(x, source = null) {
      if (x !== null && !Number.isFinite(x)) return;
      if (x === null && source !== null && state.hoverSource !== source) return;
      emit({ hoverX: x, hoverSource: x === null ? null : source });
    },
    setBrushRange(range) {
      if (range === null) {
        emit({ brushRange: null });
        return;
      }
      const next = normalizedBrush(range);
      if (!next || (state.brushRange?.[0] === next[0] && state.brushRange[1] === next[1])) return;
      emit({ brushRange: next });
    },
    setFocusedSeries(seriesId) {
      emit({ focusedSeries: seriesId });
    },
    toggleCategory(category) {
      emit({ selectedCategory: state.selectedCategory === category ? null : category });
    },
    setPinnedPoint(point) {
      if (state.pinnedPoint !== point) emit({ pinnedPoint: point && Object.freeze({ ...point }) });
    },
    togglePinnedPoint(point) {
      if (state.pinnedPoint && Math.abs(state.pinnedPoint.x - point.x) < 1e-6 && state.pinnedPoint.seriesId === point.seriesId) {
        emit({ pinnedPoint: null });
      } else {
        emit({ pinnedPoint: Object.freeze({ ...point }) });
      }
    },
    setScaleMode(mode) {
      emit({ scaleMode: mode });
    },
    resetAll() {
      emit({ ...DEFAULT_SNAPSHOT, scaleMode: initialScale });
    },
  };
}
