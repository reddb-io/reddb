import { tv } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import type { ChartSize } from "./chart";
import { HISTOGRAM_SPEC_SIZE_OPTIONS, histogramSpec } from "./histogram.spec-recipe";

/** A Histogram's four sizes, each relative to Density: the plot's height in md controls. */
export type HistogramSize = "xs" | "sm" | "md" | "lg";
export const HISTOGRAM_SIZES: readonly HistogramSize[] = HISTOGRAM_SPEC_SIZE_OPTIONS;

/** The plot's rows for each size: `xs` keeps `sm`'s three. */
export function histogramPlotSize(size: HistogramSize): ChartSize {
  return size === "xs" ? "sm" : size;
}

/**
 * The figure's width, rounding and clip are the Spec (histogram.spec.json); the size
 * sets only the plot's rows. The web adds the band laid under the pointer.
 */
const histogramFigure = tv({ extend: histogramSpec, base: "" }, typeRoleMerge);

export const histogram = tv({
  slots: {
    root: histogramFigure(),
    highlight: "pointer-events-none absolute bg-foreground/10",
  },
}, typeRoleMerge);
