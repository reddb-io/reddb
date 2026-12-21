// Generated from packages/catalogue/specs/data/heatmap.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const heatmapSpec = tv({
  base: "w-full rounded-lg overflow-hidden",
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

export type HeatmapSpecVariants = VariantProps<typeof heatmapSpec>;

export const HEATMAP_SPEC_SIZE_OPTIONS = ["xs", "sm", "md", "lg"] as const;
