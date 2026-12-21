// Generated from packages/catalogue/specs/data/tree-view.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const treeViewSpec = tv(
  {
    slots: {
      root: "min-w-0 w-full",
      row: "flex items-center gap-[var(--reddb-spatial-gap-sm)] px-[var(--reddb-spatial-inset-sm)] rounded-sm text-foreground text-body",
    },
    variants: {
      size: {
        "2xs": {
          row: "min-h-[var(--reddb-spatial-row-2xs)]",
        },
        xs: {
          row: "min-h-[var(--reddb-spatial-row-xs)]",
        },
        sm: {
          row: "min-h-[var(--reddb-spatial-row-sm)]",
        },
        md: {
          row: "min-h-[var(--reddb-spatial-row-md)]",
        },
      },
    },
    defaultVariants: {
      size: "sm",
    },
  },
  typeRoleMerge,
);

export type TreeViewSpecVariants = VariantProps<typeof treeViewSpec>;

export const TREE_VIEW_SPEC_SIZE_OPTIONS = ["2xs", "xs", "sm", "md"] as const;
