// Global Composition Context recipe (ADR 0061).
//
// Containers apply `compositionRegion(...)` on their own wrapper slots to pass
// chrome, surface, and tonal accent down through standard CSS custom property
// inheritance — replacing fragile `[&_...]` child DOM invasions.

import { tv, type VariantProps } from "./tv";
import type { CompositionChrome, CompositionSurface } from "./core/composition";
import type { Tone } from "./tone";

const CHROME = {
  default: "",
  bare: "[--reddb-composition-inset:0px]",
} as const satisfies Record<CompositionChrome, string>;

const SURFACE = {
  base: "bg-elevation-base-surface text-foreground",
  raised: "bg-elevation-raised-surface text-foreground",
  sunken: "bg-elevation-sunken-surface text-elevation-sunken-foreground",
  overlay: "bg-elevation-overlay-surface text-elevation-overlay-foreground",
} as const satisfies Record<CompositionSurface, string>;

const ACCENT_TONE = {
  neutral: "",
  info: "[--reddb-composition-accent:var(--reddb-color-feedback-info-foreground)]",
  success: "[--reddb-composition-accent:var(--reddb-color-feedback-success-foreground)]",
  warning: "[--reddb-composition-accent:var(--reddb-color-feedback-warning-foreground)]",
  danger: "[--reddb-composition-accent:var(--reddb-color-feedback-danger-foreground)]",
} as const satisfies Record<Tone, string>;

export const compositionRegion = tv({
  variants: {
    chrome: CHROME,
    surface: SURFACE,
    accentTone: ACCENT_TONE,
  },
  defaultVariants: {
    chrome: "default",
    accentTone: "neutral",
  },
});

export type CompositionRegionVariants = VariantProps<typeof compositionRegion>;
export {
  COMPOSITION_CHROMES,
  COMPOSITION_CSS_VARS,
  COMPOSITION_SURFACES,
  type CompositionChrome,
  type CompositionSurface,
} from "./core/composition";
