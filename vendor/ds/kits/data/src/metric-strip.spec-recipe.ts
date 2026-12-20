// Generated from packages/catalogue/specs/data/metric-strip.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const metricStripSpec = tv({
  base: "grid gap-[var(--reddb-spatial-layout-gap-md)] min-w-0 w-full",
  variants: {
    size: {
      xs: "gap-[var(--reddb-spatial-gap-md)]",
      sm: "gap-[var(--reddb-spatial-gap-lg)]",
      md: "",
      lg: "gap-[var(--reddb-spatial-layout-gap-lg)]",
    },
  },
  defaultVariants: {
    size: "md",
  },
});

export type MetricStripSpecVariants = VariantProps<typeof metricStripSpec>;

export const METRIC_STRIP_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
