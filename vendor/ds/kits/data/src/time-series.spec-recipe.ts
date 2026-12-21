// Generated from packages/catalogue/specs/data/time-series.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const timeSeriesSpec = tv(
  {
    slots: {
      root: "flex flex-col min-h-0 min-w-0 w-full rounded-lg text-foreground overflow-hidden",
      legend: "flex flex-wrap gap-[var(--reddb-spatial-gap-sm)]",
      legendItem: "inline-flex items-center justify-center gap-[var(--reddb-spatial-gap-sm)] px-[var(--reddb-spatial-gap-sm)] min-h-[var(--reddb-spatial-control-height-sm)] min-w-[var(--reddb-spatial-target-min)] rounded-md",
      legendLabel: "text-caption",
      readout: "flex flex-wrap items-center gap-[var(--reddb-spatial-layout-gap-sm)] min-h-[var(--reddb-spatial-control-height-md)] shrink-0 text-ink-muted text-caption numeric",
      readingValue: "text-foreground font-medium",
    },
    variants: {
      size: {
        xs: {
          readout: "gap-[var(--reddb-spatial-gap-sm)]",
        },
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

export type TimeSeriesSpecVariants = VariantProps<typeof timeSeriesSpec>;

export const TIME_SERIES_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
