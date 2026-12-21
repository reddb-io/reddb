// Generated from packages/catalogue/specs/data/virtual-list.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const virtualListSpec = tv(
  {
    slots: {
      root: "min-w-0 rounded-md border border-muted text-foreground",
      row: "min-w-0 overflow-hidden",
      empty: "p-[var(--reddb-spatial-inset-md)] text-ink-muted text-body",
    },
    variants: {
      size: {
        xs: {},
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

export type VirtualListSpecVariants = VariantProps<typeof virtualListSpec>;

export const VIRTUAL_LIST_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
