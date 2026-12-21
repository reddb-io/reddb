// Generated from packages/catalogue/specs/data/bullet-chart.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const bulletChartSpec = tv(
  {
    slots: {
      root: "flex flex-col min-w-0 w-full text-foreground",
      label: "text-foreground text-caption font-medium truncate",
      subtitle: "text-ink-muted text-caption truncate",
      track: "min-h-[var(--reddb-spatial-control-height-sm)] w-full rounded-sm bg-elevation-sunken-surface overflow-hidden",
      value: "text-foreground text-caption font-medium font-code numeric text-end",
    },
    variants: {
      size: {
        xs: {
          track: "min-h-[var(--reddb-spatial-control-height-xs)]",
        },
        sm: {},
        md: {
          track: "min-h-[var(--reddb-spatial-control-height-md)]",
        },
        lg: {
          track: "min-h-[var(--reddb-spatial-control-height-lg)]",
        },
      },
    },
    defaultVariants: {
      size: "sm",
    },
  },
  typeRoleMerge,
);

export type BulletChartSpecVariants = VariantProps<typeof bulletChartSpec>;

export const BULLET_CHART_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
