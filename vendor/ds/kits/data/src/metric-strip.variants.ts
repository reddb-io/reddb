import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { metricStripSpec } from "./metric-strip.spec-recipe";

// The Spec (metric-strip.spec.json) owns the grid, its width and each size's
// gutter. The web adds the auto-fit columns, each at least seven md controls
// wide; each KpiCard lines its rows up with the strip's through a subgrid.
export const metricStrip = tv({
  extend: metricStripSpec,
  base: "grid-cols-[repeat(auto-fit,minmax(min(100%,calc(var(--reddb-spatial-control-height-md)*7)),1fr))]",
  defaultVariants: { size: "md" },
}, typeRoleMerge);

export type MetricStripVariants = VariantProps<typeof metricStrip>;
