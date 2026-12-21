// Generated from packages/catalogue/specs/data/sparkline.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const sparklineSpec = tv({
  base: "text-foreground overflow-visible",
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

export type SparklineSpecVariants = VariantProps<typeof sparklineSpec>;

export const SPARKLINE_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
