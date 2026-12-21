// Generated from packages/catalogue/specs/data/summary-table.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const summaryTableSpec = tv({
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
    size: "md",
  },
});

export type SummaryTableSpecVariants = VariantProps<typeof summaryTableSpec>;

export const SUMMARY_TABLE_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
