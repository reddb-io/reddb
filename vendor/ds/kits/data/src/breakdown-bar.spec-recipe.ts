// Generated from packages/catalogue/specs/data/breakdown-bar.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const breakdownBarSpec = tv(
  {
    slots: {
      root: "grid gap-[var(--reddb-spatial-gap-sm)] min-w-0",
      track: "flex flex-row min-h-[var(--reddb-spatial-control-height-sm)] rounded-md bg-muted overflow-hidden",
      legend: "flex flex-row flex-wrap gap-[var(--reddb-spatial-gap-md)] min-w-0",
      group: "inline-flex items-center gap-[var(--reddb-spatial-gap-sm)] min-h-[var(--reddb-spatial-control-height-sm)] text-caption",
      amount: "text-ink-muted numeric",
    },
    variants: {
      size: {
        xs: {
          track: "min-h-[var(--reddb-spatial-control-height-xs)]",
          group: "min-h-[var(--reddb-spatial-control-height-xs)]",
        },
        sm: {},
        md: {
          track: "min-h-[var(--reddb-spatial-control-height-md)]",
          group: "min-h-[var(--reddb-spatial-control-height-md)] text-label",
        },
        lg: {
          track: "min-h-[var(--reddb-spatial-control-height-lg)]",
          group: "min-h-[var(--reddb-spatial-control-height-lg)] text-body",
        },
      },
    },
    defaultVariants: {
      size: "sm",
    },
  },
  typeRoleMerge,
);

export type BreakdownBarSpecVariants = VariantProps<typeof breakdownBarSpec>;

export const BREAKDOWN_BAR_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
