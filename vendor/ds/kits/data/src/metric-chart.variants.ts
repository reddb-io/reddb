import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import type { ChartSize } from "./chart";
import { METRIC_CHART_SPEC_SIZE_OPTIONS, metricChartSpec } from "./metric-chart.spec-recipe";

/** A MetricChart's four sizes, each relative to Density; `sm` is the summary's default, `md` the full chart's. */
export const METRIC_CHART_SIZES = METRIC_CHART_SPEC_SIZE_OPTIONS;
export type MetricChartSize = (typeof METRIC_CHART_SIZES)[number];

/** The plot's height for each size: `xs` keeps the summary's three rows. */
export function metricChartPlotSize(size: MetricChartSize): ChartSize {
  return size === "xs" ? "sm" : size;
}

// The card is the Spec's (metric-chart.spec.json): the root's column, inset,
// surface and edge, the header row, each part's type role and ink, the legend's
// rows and each size's inset, gap and reading role. What stays here is the web's
// own: paragraph margins and the legend row's quiet-control states.
export const metricChart = tv({
  extend: metricChartSpec,
  slots: {
    root: "",
    header: "",
    identity: "",
    label: "m-0",
    value: "m-0",
    description: "m-0",
    actions: "",
    legend: "",
    legendItem: "",
    legendValue: "",
  },
}, typeRoleMerge);

export type MetricChartVariants = VariantProps<typeof metricChart>;
