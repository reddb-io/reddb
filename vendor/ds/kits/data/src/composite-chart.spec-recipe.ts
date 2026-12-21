// Generated from packages/catalogue/specs/data/composite-chart.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const compositeChartSpec = tv(
  {
    slots: {
      root: "min-w-0 text-foreground",
      panel: "flex flex-col min-h-0 min-w-0",
      toolbar: "flex flex-row flex-wrap items-center justify-between gap-[var(--reddb-spatial-gap-md)] shrink-0",
      legend: "flex flex-row flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)] min-w-0",
      legendItem: "inline-flex items-center justify-center gap-[var(--reddb-spatial-gap-sm)] px-[var(--reddb-spatial-gap-sm)] min-h-[var(--reddb-spatial-control-height-sm)] min-w-[var(--reddb-spatial-target-min)] rounded-md text-caption",
      swatch: "shrink-0",
      readout: "flex flex-row flex-wrap items-center gap-[var(--reddb-spatial-gap-md)] py-[var(--reddb-spatial-gap-sm)] shrink-0 text-ink-muted text-caption numeric",
      axes: "text-ink-muted text-caption",
      header: "flex flex-row items-center justify-between gap-[var(--reddb-spatial-gap-md)] pb-[var(--reddb-spatial-gap-sm)] shrink-0",
    },
    variants: {
      size: {
        xs: {},
        sm: {},
        md: {},
        lg: {},
      },
    },
    defaultVariants: {
      size: "md",
    },
  },
  typeRoleMerge,
);

export type CompositeChartSpecVariants = VariantProps<typeof compositeChartSpec>;

export const COMPOSITE_CHART_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
