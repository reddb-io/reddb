import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import { tv } from "@reddb-io/design-system/base/recipes";
import type { ChartSize } from "./chart";
import { COMPOSITE_CHART_SPEC_SIZE_OPTIONS, compositeChartSpec } from "./composite-chart.spec-recipe";

/** A composite chart's four sizes, from its Spec: the plot's height in md controls. */
export const COMPOSITE_CHART_SIZES = COMPOSITE_CHART_SPEC_SIZE_OPTIONS;
export type CompositeChartSize = (typeof COMPOSITE_CHART_SIZES)[number];

/** The plot's rows for a size: `xs` keeps `sm`'s three. Omitted, the layout chooses. */
export function compositePlotSize(size: CompositeChartSize | undefined): ChartSize | undefined {
  return size === "xs" ? "sm" : size;
}

/**
 * One compact, framework-independent mixed-chart surface. The panel, toolbar, legend,
 * toggles, readout, axis key and dialog header are the Spec (composite-chart.spec.json);
 * the web adds the plot's clip and focus ring, the empty state, the dialog's frame and
 * the LayerChart surface colours.
 */
export const compositeChart = tv({
  extend: compositeChartSpec,
  slots: {
    root: "contain-inline-size",
    panel: "relative m-0 [--color-surface-100:var(--reddb-color-background)] [--color-surface-200:var(--reddb-color-muted)] [--color-surface-300:var(--reddb-color-muted)] [--color-surface-content:var(--reddb-color-foreground)]",
    toolbar: "gap-y-[var(--reddb-spatial-gap-sm)]",
    legendItem: "max-w-full aria-[pressed=false]:text-ink-muted",
    swatch: "w-[var(--reddb-spatial-inset-sm)]",
    plot: "relative min-h-0 min-w-0 overflow-hidden focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-focus",
    readout: "gap-y-[var(--reddb-spatial-gap-sm)]",
    empty: "absolute inset-0 flex items-center justify-center p-[var(--reddb-spatial-inset-sm)] text-caption text-ink-muted",
    dialog: "m-0 h-dvh max-h-dvh w-dvw max-w-none rounded-none p-[var(--reddb-spatial-inset-sm)]",
  },
}, typeRoleMerge);
