import { tv, type VariantProps } from "tailwind-variants";
import { typeRoleMerge } from "./type-roles";

const role = (name: string) =>
  `[--reddb-glyph-size:var(--reddb-type-${name}-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-${name}-glyph-gap)]`;

// Beside its sentence the spinner is a glyph paired with a label, so it
// follows the sentence's type role (ADR 0054): a caption's 12px glyph at 4px,
// running text's 16px at 8px, the same at every Density.
const SIZE = {
  sm: { root: role("caption"), label: "text-caption" },
  md: { root: role("label"), label: "text-body" },
  lg: { root: role("body"), label: "text-base" },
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
    spinner: "shrink-0 motion-safe:animate-spin motion-reduce:animate-pulse text-primary-text",
    track: "fill-none stroke-current opacity-25 motion-reduce:opacity-50",
    head: "fill-none stroke-current",
    label: "leading-tight",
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
