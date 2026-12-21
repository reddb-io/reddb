// Generated from packages/catalogue/specs/data/donut-chart.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const donutChartSpec = tv(
  {
    slots: {
      root: "flex flex-col gap-[var(--reddb-spatial-gap-md)] min-h-0 min-w-0 text-foreground",
      toolbar: "flex flex-row flex-wrap items-center justify-between gap-[var(--reddb-spatial-gap-sm)] min-w-0",
      title: "text-caption font-medium",
      description: "text-ink-muted text-caption",
      legend: "flex flex-wrap gap-[var(--reddb-spatial-gap-sm)] min-w-0 text-caption",
      item: "inline-flex items-center gap-[var(--reddb-spatial-gap-sm)] min-h-[var(--reddb-spatial-control-height-sm)] text-caption font-sans",
      swatch: "size-[var(--reddb-spatial-icon-size-sm)] shrink-0 rounded-full",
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

export type DonutChartSpecVariants = VariantProps<typeof donutChartSpec>;

export const DONUT_CHART_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
