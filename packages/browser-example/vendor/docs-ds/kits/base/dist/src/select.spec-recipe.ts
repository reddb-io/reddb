// Generated from packages/catalogue/specs/base/select.spec.json.
// Do not edit: change the Spec and run `pnpm --filter @reddb-io/catalogue spec:build`.
import { tv, type VariantProps } from "./tv";

export const selectSpec = tv({
  base: "flex items-center w-full rounded-md border border-control-edge",
  variants: {
    size: {
      "3xs": "px-[var(--reddb-spatial-gap-sm)] min-h-[var(--reddb-spatial-control-height-3xs)]",
      "2xs": "px-[var(--reddb-spatial-gap-sm)] min-h-[var(--reddb-spatial-control-height-2xs)]",
      xs: "px-[var(--reddb-spatial-gap-md)] min-h-[var(--reddb-spatial-control-height-xs)]",
      sm: "px-[var(--reddb-spatial-inset-sm)] min-h-[var(--reddb-spatial-control-height-sm)]",
      md: "px-[var(--reddb-spatial-inset-md)] min-h-[var(--reddb-spatial-control-height-md)]",
      lg: "px-[var(--reddb-spatial-inset-lg)] min-h-[var(--reddb-spatial-control-height-lg)]",
      xl: "px-[var(--reddb-spatial-inset-lg)] min-h-[var(--reddb-spatial-control-height-xl)]",
      "2xl": "px-[var(--reddb-spatial-inset-lg)] min-h-[var(--reddb-spatial-control-height-2xl)]",
    },
    emphasis: {
      default: "font-medium",
      strong: "font-bold",
    },
    series: {
      none: "",
      "series-1": "text-series-1-text",
      "series-2": "text-series-2-text",
      "series-3": "text-series-3-text",
      "series-4": "text-series-4-text",
      "series-5": "text-series-5-text",
      "series-6": "text-series-6-text",
      "series-highlight": "text-series-highlight-text",
    },
  },
  defaultVariants: {
    size: "md",
    emphasis: "default",
    series: "none",
  },
});

export type SelectSpecVariants = VariantProps<typeof selectSpec>;

export const SELECT_SPEC_SIZE_OPTIONS = ["3xs", "2xs", "xs", "sm", "md", "lg", "xl", "2xl"] as const;
export const SELECT_SPEC_EMPHASIS_OPTIONS = ["default", "strong"] as const;
export const SELECT_SPEC_SERIES_OPTIONS = ["none", "series-1", "series-2", "series-3", "series-4", "series-5", "series-6", "series-highlight"] as const;
