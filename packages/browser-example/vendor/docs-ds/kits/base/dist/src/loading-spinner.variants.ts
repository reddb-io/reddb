import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

// The quarter arc every busy surface draws: LoadingIndicator's `spinner`
// variant, a Card's `busy` and a collection's refresh. The arc lives here
// alone so a surface that only ever spins carries none of the other shapes,
// the field's progress or the value ticker. LoadingIndicator builds its
// spinner from these same classes, so the two cannot drift apart.
//
// Calm keeps the arc turning (`reddb-activity-loop`): it is already a plain
// linear spin. Reduced motion stops the turn and pulses the arc instead, so
// the wait still reads as activity and never as a frozen mark.

// Keep the pair literal so Tailwind sees every class in a standalone build.
// A visible spinner follows its adjacent text even in a nested Theme.
export const LOADING_SPINNER_SIZE = {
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
export const LOADING_SPINNER_LONE = {
  sm: "size-[var(--reddb-spatial-icon-size-sm)]",
  md: "size-[var(--reddb-spatial-icon-size-md)]",
  lg: "size-[var(--reddb-spatial-icon-size-lg)]",
} as const;

export const LOADING_SPINNER_SLOTS = {
  root: "inline-flex items-center justify-center gap-[var(--reddb-glyph-gap)] text-ink-muted",
  spinner: "shrink-0 motion-safe:animate-spin reddb-activity-loop motion-reduce:animate-pulse text-primary-text",
  track: "fill-none stroke-current opacity-25 motion-reduce:opacity-50",
  head: "fill-none stroke-current",
  label: "",
} as const;

export const LOADING_SPINNER_LABEL_HIDDEN = {
  true: { label: "sr-only" },
  false: { label: "", spinner: "size-[var(--reddb-glyph-size)]" },
} as const;

export const LOADING_SPINNER_LONE_COMPOUNDS = (Object.keys(LOADING_SPINNER_LONE) as (keyof typeof LOADING_SPINNER_LONE)[]).map((size) => ({
  size,
  labelHidden: true,
  class: { spinner: LOADING_SPINNER_LONE[size] },
}));

export const loadingSpinner = tv({
  slots: LOADING_SPINNER_SLOTS,
  variants: {
    size: LOADING_SPINNER_SIZE,
    labelHidden: LOADING_SPINNER_LABEL_HIDDEN,
  },
  compoundVariants: LOADING_SPINNER_LONE_COMPOUNDS,
  defaultVariants: { size: "md", labelHidden: false },
}, typeRoleMerge);

export type LoadingSpinnerVariants = VariantProps<typeof loadingSpinner>;
