// Generated from packages/catalogue/specs/data/metric-chart.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const metricChartSpec = tv(
  {
    slots: {
      root: "flex flex-col gap-[var(--reddb-spatial-layout-gap-sm)] p-[var(--reddb-spatial-inset-md)] min-w-0 rounded-lg bg-elevation-raised-surface border border-muted text-foreground",
      header: "flex flex-row items-start justify-between gap-[var(--reddb-spatial-gap-md)] min-w-0",
      identity: "flex flex-col min-w-0",
      label: "text-ink-muted text-caption",
      value: "text-title numeric",
      description: "text-ink-muted text-caption",
      actions: "flex flex-row items-center gap-[var(--reddb-spatial-gap-sm)] shrink-0",
      legend: "grid gap-[var(--reddb-spatial-gap-sm)]",
      legendItem: "flex flex-row items-center gap-[var(--reddb-spatial-gap-md)] min-h-[var(--reddb-spatial-control-height-sm)] min-w-0 rounded-md text-caption",
      legendValue: "shrink-0 text-ink-muted numeric",
    },
    variants: {
      size: {
        xs: {
          root: "gap-[var(--reddb-spatial-gap-sm)] p-[var(--reddb-spatial-inset-sm)]",
          value: "text-heading",
        },
        sm: {},
        md: {},
        lg: {
          root: "gap-[var(--reddb-spatial-layout-gap-md)] p-[var(--reddb-spatial-inset-lg)]",
        },
      },
    },
    defaultVariants: {
      size: "sm",
    },
  },
  typeRoleMerge,
);

export type MetricChartSpecVariants = VariantProps<typeof metricChartSpec>;

export const METRIC_CHART_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
