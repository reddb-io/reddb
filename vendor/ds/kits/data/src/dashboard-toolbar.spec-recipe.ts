// Generated from packages/catalogue/specs/data/dashboard-toolbar.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const dashboardToolbarSpec = tv(
  {
    slots: {
      root: "flex flex-row flex-wrap items-center justify-between gap-[var(--reddb-spatial-gap-sm)] px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-gap-sm)] min-w-0 w-full rounded-md bg-elevation-raised-surface border border-muted text-foreground text-caption",
      identity: "flex flex-row items-center gap-[var(--reddb-spatial-gap-md)] min-w-0",
      facets: "flex flex-row flex-wrap items-center gap-[var(--reddb-spatial-gap-md)] min-w-0",
      actions: "flex flex-row flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)] min-w-0",
      group: "inline-flex flex-wrap items-center p-[var(--reddb-spatial-gap-sm)] rounded-md bg-elevation-sunken-surface border border-muted font-code",
      live: "inline-flex items-center justify-center gap-[var(--reddb-spatial-gap-sm)] px-[var(--reddb-spatial-inset-sm)] min-h-[var(--reddb-spatial-control-height-sm)] min-w-[var(--reddb-spatial-target-min)] shrink-0 rounded-full font-medium font-code numeric",
      action: "inline-flex items-center justify-center px-[var(--reddb-spatial-inset-sm)] min-h-[var(--reddb-spatial-control-height-sm)] min-w-[var(--reddb-spatial-target-min)] rounded-sm font-code numeric",
    },
    variants: {
      size: {
        xs: {
          root: "py-0",
          group: "p-0",
          live: "min-h-[var(--reddb-spatial-control-height-xs)]",
          action: "min-h-[var(--reddb-spatial-control-height-xs)]",
        },
        sm: {},
        md: {
          root: "text-label",
          live: "min-h-[var(--reddb-spatial-control-height-md)]",
          action: "min-h-[var(--reddb-spatial-control-height-md)]",
        },
        lg: {
          root: "px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-gap-md)] text-label",
          live: "min-h-[var(--reddb-spatial-control-height-lg)]",
          action: "min-h-[var(--reddb-spatial-control-height-lg)]",
        },
      },
    },
    defaultVariants: {
      size: "sm",
    },
  },
  typeRoleMerge,
);

export type DashboardToolbarSpecVariants = VariantProps<typeof dashboardToolbarSpec>;

export const DASHBOARD_TOOLBAR_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
