import { tv } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import type { ChartSize } from "./chart";
import { DONUT_CHART_SPEC_SIZE_OPTIONS, donutChartSpec } from "./donut-chart.spec-recipe";
import { pieChartSpec } from "./pie-chart.spec-recipe";

/** A circular chart's four sizes, from its Spec: the plot's height in md controls. */
export const CIRCULAR_CHART_SIZES = DONUT_CHART_SPEC_SIZE_OPTIONS;
export type CircularChartSize = (typeof CIRCULAR_CHART_SIZES)[number];

/** The plot's rows for a size: `xs` keeps `sm`'s three. Omitted, the layout chooses. */
export function circularPlotSize(size: CircularChartSize | undefined): ChartSize | undefined {
  return size === "xs" ? "sm" : size;
}

// The figure, its toolbar, title, legend, toggles and swatches are each chart's Spec
// (donut-chart.spec.json, pie-chart.spec.json). The web adds the plot's grid, the
// center's box and the rule under a pressed toggle.
const extras = {
  plot: "relative grid min-h-0 min-w-0 flex-1 place-items-center",
  center: "pointer-events-none absolute grid place-items-center overflow-hidden",
  item: "border-b-2 border-transparent aria-pressed:border-foreground",
};
export const donutChart = tv({ extend: donutChartSpec, slots: extras }, typeRoleMerge);
export const pieChart = tv({ extend: pieChartSpec, slots: extras }, typeRoleMerge);
/** The parts DonutChart and PieChart share, as DonutChart's Spec draws them. */
export const circularChart = donutChart;
