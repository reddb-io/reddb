import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { GAUGE_CHART_SPEC_SIZE_OPTIONS, gaugeChartSpec } from "./gauge-chart.spec-recipe";

/** A GaugeChart's four sizes, each relative to Density; `md` is the default card. */
export const GAUGE_CHART_SIZES = GAUGE_CHART_SPEC_SIZE_OPTIONS;
export type GaugeChartSize = (typeof GAUGE_CHART_SIZES)[number];

/**
 * The arc's height at each size, in pixels. The SVG keeps its 160 × 94 view box, so the
 * value and the range scale with the arc. GPUI reads the same steps.
 */
export const GAUGE_CHART_PLOT_HEIGHTS: Readonly<Record<GaugeChartSize, number>> = {
  xs: 80,
  sm: 104,
  md: 128,
  lg: 160,
};

// The Spec (gauge-chart.spec.json) owns the card's flex column, its inset, rhythm, radius,
// border and surface, the header row, the label's, tag's and subtitle's roles, and the label's
// wide tracking. The web adds the label's capitals and the plot's box.
export const gaugeChart = tv({
  extend: gaugeChartSpec,
  slots: {
    root: "relative m-0 h-full",
    header: "",
    label: "truncate uppercase",
    tag: "shrink-0",
    subtitle: "truncate",
    plot: "flex min-h-0 flex-1 items-center justify-center",
    svg: "h-full w-full overflow-visible",
  },
  defaultVariants: { size: "md" },
}, typeRoleMerge);

export type GaugeChartVariants = VariantProps<typeof gaugeChart>;

/** The size a GaugeChart draws: `size` when given, else `xs` for `compact`, else `md`. */
export function gaugeChartSize(size: GaugeChartSize | undefined, compact: boolean): GaugeChartSize {
  return size ?? (compact ? "xs" : "md");
}
