import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

// Keep the pair literal so Tailwind sees every class in a standalone build.
// A visible spinner follows its adjacent text even in a nested Theme (ADR 0054).
const SIZE = {
  sm: {
    root: "[--reddb-glyph-size:var(--reddb-type-caption-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-caption-glyph-gap)]",
    label: "text-caption leading-tight",
  },
  md: {
    root: "[--reddb-glyph-size:var(--reddb-type-label-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-label-glyph-gap)]",
    label: "text-label font-regular leading-tight",
  },
  lg: {
    root: "[--reddb-glyph-size:var(--reddb-type-body-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-body-glyph-gap)]",
    label: "text-body leading-tight",
  },
} as const;

// With its sentence hidden the spinner stands alone, so it keeps the Icon's
// Density-responsive size role of the same name instead.
const LONE = {
  sm: "size-[var(--reddb-spatial-icon-size-sm)]",
  md: "size-[var(--reddb-spatial-icon-size-md)]",
  lg: "size-[var(--reddb-spatial-icon-size-lg)]",
} as const;

export const loadingIndicator = tv({
  slots: {
    root: "inline-flex items-center justify-center gap-[var(--reddb-glyph-gap)] text-ink-muted",
    spinner: "shrink-0 motion-safe:animate-spin reddb-motion-loop motion-reduce:animate-pulse text-primary-text",
    track: "fill-none stroke-current opacity-25 motion-reduce:opacity-50",
    head: "fill-none stroke-current",
    label: "",
  },
  variants: {
    size: SIZE,
    labelHidden: {
      true: { label: "sr-only" },
      false: { label: "", spinner: "size-[var(--reddb-glyph-size)]" },
    },
  },
  compoundVariants: (Object.keys(LONE) as (keyof typeof LONE)[]).map((size) => ({
    size,
    labelHidden: true,
    class: { spinner: LONE[size] },
  })),
  defaultVariants: { size: "md", labelHidden: false },
}, typeRoleMerge);

export type LoadingIndicatorVariants = VariantProps<typeof loadingIndicator>;
export type LoadingIndicatorSize = NonNullable<LoadingIndicatorVariants["size"]>;
export const LOADING_INDICATOR_SIZES = Object.keys(SIZE) as readonly LoadingIndicatorSize[];
