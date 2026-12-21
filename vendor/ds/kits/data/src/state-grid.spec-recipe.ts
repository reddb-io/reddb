// Generated from packages/catalogue/specs/data/state-grid.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const stateGridSpec = tv(
  {
    slots: {
      root: "min-w-0 text-foreground",
      grid: "grid gap-[var(--reddb-spatial-gap-sm)]",
      cell: "grid gap-[var(--reddb-spatial-gap-sm)] p-[var(--reddb-spatial-inset-sm)] min-w-0 h-full rounded-md bg-elevation-raised-surface border border-control-edge text-foreground",
      title: "text-body font-medium",
      description: "text-ink-muted text-caption",
    },
    variants: {
      size: {
        xs: {
          cell: "p-[var(--reddb-spatial-gap-sm)]",
        },
        sm: {
          cell: "p-[var(--reddb-spatial-gap-md)]",
        },
        md: {},
        lg: {
          grid: "gap-[var(--reddb-spatial-gap-md)]",
          cell: "gap-[var(--reddb-spatial-gap-md)] p-[var(--reddb-spatial-inset-md)]",
        },
      },
    },
    defaultVariants: {
      size: "md",
    },
  },
  typeRoleMerge,
);

export type StateGridSpecVariants = VariantProps<typeof stateGridSpec>;

export const STATE_GRID_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
