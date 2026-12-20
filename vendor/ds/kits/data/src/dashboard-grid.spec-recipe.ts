// Generated from packages/catalogue/specs/data/dashboard-grid.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const dashboardGridSpec = tv({
  base: "grid gap-[var(--reddb-spatial-gap-md)] min-w-0 w-full",
  variants: {
    size: {
      xs: "gap-[var(--reddb-spatial-gap-sm)]",
      sm: "",
      md: "gap-[var(--reddb-spatial-gap-lg)]",
      lg: "gap-[var(--reddb-spatial-layout-gap-md)]",
    },
  },
  defaultVariants: {
    size: "sm",
  },
});

export type DashboardGridSpecVariants = VariantProps<typeof dashboardGridSpec>;

export const DASHBOARD_GRID_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
