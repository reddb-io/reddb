// Generated from packages/catalogue/specs/data/json-tree.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const jsonTreeSpec = tv({
  base: "min-w-0",
  variants: {
    size: {
      xs: "",
      sm: "",
      md: "",
      lg: "",
    },
  },
  defaultVariants: {
    size: "xs",
  },
});

export type JsonTreeSpecVariants = VariantProps<typeof jsonTreeSpec>;

export const JSON_TREE_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
