// Generated from packages/catalogue/specs/data/histogram.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const histogramSpec = tv({
  base: "min-w-0 w-full rounded-lg text-foreground overflow-hidden",
  variants: {
    size: {
      xs: "",
      sm: "",
      md: "",
      lg: "",
    },
  },
  defaultVariants: {
    size: "lg",
  },
});

export type HistogramSpecVariants = VariantProps<typeof histogramSpec>;

export const HISTOGRAM_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
