// Generated from packages/catalogue/specs/data/dashboard-period-filter.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const dashboardPeriodFilterSpec = tv({
  slots: {
    trigger: "flex items-center w-full rounded-md border border-control-edge",
  },
  variants: {
    size: {
      xs: {
        trigger: "px-[var(--reddb-spatial-gap-md)] min-h-[var(--reddb-spatial-control-height-xs)]",
      },
      sm: {
        trigger: "px-[var(--reddb-spatial-inset-sm)] min-h-[var(--reddb-spatial-control-height-sm)]",
      },
      md: {
        trigger: "px-[var(--reddb-spatial-inset-md)] min-h-[var(--reddb-spatial-control-height-md)]",
      },
      lg: {
        trigger: "px-[var(--reddb-spatial-inset-lg)] min-h-[var(--reddb-spatial-control-height-lg)]",
      },
    },
  },
  defaultVariants: {
    size: "md",
  },
});

export type DashboardPeriodFilterSpecVariants = VariantProps<typeof dashboardPeriodFilterSpec>;

export const DASHBOARD_PERIOD_FILTER_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
