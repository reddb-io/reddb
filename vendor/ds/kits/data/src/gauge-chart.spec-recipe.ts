// Generated from packages/catalogue/specs/data/gauge-chart.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const gaugeChartSpec = tv(
  {
    slots: {
      root: "flex flex-col justify-between gap-[var(--reddb-spatial-gap-md)] p-[var(--reddb-spatial-inset-md)] min-w-0 w-full rounded-md bg-elevation-raised-surface border border-muted",
      header: "flex items-center justify-between gap-[var(--reddb-spatial-gap-sm)] min-w-0 w-full",
      label: "min-w-0 text-ink-muted text-caption tracking-wide",
      tag: "text-foreground text-caption font-medium font-code numeric",
      subtitle: "text-ink-muted text-caption text-center",
    },
    variants: {
      size: {
        xs: {
          root: "gap-[var(--reddb-spatial-gap-sm)] p-[var(--reddb-spatial-inset-sm)]",
        },
        sm: {
          root: "gap-[var(--reddb-spatial-gap-sm)] p-[var(--reddb-spatial-inset-sm)]",
        },
        md: {},
        lg: {
          root: "gap-[var(--reddb-spatial-gap-lg)] p-[var(--reddb-spatial-inset-lg)]",
        },
      },
    },
    defaultVariants: {
      size: "md",
    },
  },
  typeRoleMerge,
);

export type GaugeChartSpecVariants = VariantProps<typeof gaugeChartSpec>;

export const GAUGE_CHART_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
