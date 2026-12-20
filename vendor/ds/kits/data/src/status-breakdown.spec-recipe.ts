// Generated from packages/catalogue/specs/data/status-breakdown.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const statusBreakdownSpec = tv(
  {
    slots: {
      root: "grid gap-[var(--reddb-spatial-gap-sm)] min-w-0 text-foreground",
      heading: "flex flex-row flex-wrap items-baseline justify-between gap-[var(--reddb-spatial-gap-md)] text-body font-medium",
      total: "text-ink-muted text-caption font-regular numeric",
      track: "flex flex-row rounded-sm bg-muted overflow-hidden",
      list: "flex flex-row flex-wrap gap-[var(--reddb-spatial-gap-md)] min-w-0",
      item: "inline-flex items-center gap-[var(--reddb-spatial-gap-sm)] min-h-[var(--reddb-spatial-control-height-sm)] min-w-0 rounded-sm text-caption",
      count: "shrink-0 font-code numeric",
      empty: "text-ink-muted text-caption",
    },
    variants: {
      size: {
        xs: {
          heading: "text-label",
          item: "min-h-[var(--reddb-spatial-control-height-xs)]",
        },
        sm: {},
        md: {
          item: "min-h-[var(--reddb-spatial-control-height-md)] text-label",
        },
        lg: {
          item: "min-h-[var(--reddb-spatial-control-height-lg)] text-body",
        },
      },
    },
    defaultVariants: {
      size: "sm",
    },
  },
  typeRoleMerge,
);

export type StatusBreakdownSpecVariants = VariantProps<typeof statusBreakdownSpec>;

export const STATUS_BREAKDOWN_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
