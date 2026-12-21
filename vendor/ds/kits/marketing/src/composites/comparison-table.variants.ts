import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

/** Token-only arrangement for a competitor feature matrix. */
export const comparisonTable = tv({
  slots: {
    root: "w-full min-w-0",
  },
});

export type ComparisonTableVariants = VariantProps<typeof comparisonTable>;
