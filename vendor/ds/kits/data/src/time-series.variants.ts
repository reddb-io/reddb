import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import type { ChartSize } from "./chart";
import { TIME_SERIES_SPEC_SIZE_OPTIONS, timeSeriesSpec } from "./time-series.spec-recipe";

/** A TimeSeries' four sizes, each relative to Density; omitted, the layout picks the plot's rows. */
export const TIME_SERIES_SIZES = TIME_SERIES_SPEC_SIZE_OPTIONS;
export type TimeSeriesSize = (typeof TIME_SERIES_SIZES)[number];

/** The plot's rows for each size: `xs` keeps `sm`'s three. */
export function timeSeriesPlotSize(size: TimeSeriesSize | undefined): ChartSize | undefined {
  return size === "xs" ? "sm" : size;
}

// The chrome is the Spec's (time-series.spec.json): the figure's column and
// rounding, the legend's toggles, the readout's row and each size's rhythm. What
// stays here is the web's own: a toggle's pressed ink, its swatch, and the
// readout's tighter row gap when it wraps.
export const timeSeries = tv({
  extend: timeSeriesSpec,
  slots: {
    root: "",
    legend: "",
    legendItem: "max-w-full aria-[pressed=false]:text-ink-muted",
    swatch: "size-[var(--reddb-spatial-gap-md)] rounded-full border border-current",
    legendLabel: "",
    readout: "gap-y-[var(--reddb-spatial-gap-sm)]",
    readingValue: "",
  },
}, typeRoleMerge);

export type TimeSeriesVariants = VariantProps<typeof timeSeries>;
