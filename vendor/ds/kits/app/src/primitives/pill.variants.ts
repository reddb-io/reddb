// Pill's styling. See button.variants.ts for the split, the colour rule and the
// spatial rule — under which only the medium size's inset lands on a role the
// axis ships. The small size is a notch below the narrowest one, and a value
// the axis has no role for stays a step rather than being pushed onto the
// nearest, which would move what the neutral stop renders.
//
// A Pill is round-ended (`rounded-full`) and stands on its own: a filter that
// is on, a tag, a selected facet. That is why it — unlike Badge — has a size
// axis and a dismissible affordance.
//
// What a Pill means is `tone`, the one semantic vocabulary (ADR 0026), and how
// strongly it is drawn is `variant`, its emphasis axis — the same two axes, and
// the same pairs, as the Base Badge, so a `tone="warning"` Pill and a
// `tone="warning"` Badge are one Feedback Role. No tone fills with the Brand
// red: red on a status is danger (ADR 0023).

import { TONES, hitArea, type Tone, typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

/** How strongly a Pill's tone is drawn — its emphasis axis. */
export const PILL_VARIANTS = ["tinted", "filled", "outline"] as const;
export type PillVariant = (typeof PILL_VARIANTS)[number];

/** The tones a Pill accepts: the shared vocabulary (ADR 0026). */
export const PILL_TONES = TONES;
export type PillTone = Tone;

const APPEARANCE = {
  tinted: {
    neutral: "border-transparent bg-muted text-foreground",
    info: "border-transparent bg-feedback-info-surface text-feedback-info-foreground",
    success: "border-transparent bg-feedback-success-surface text-feedback-success-foreground",
    warning: "border-transparent bg-feedback-warning-surface text-feedback-warning-foreground",
    danger: "border-transparent bg-feedback-danger-surface text-feedback-danger-foreground",
  },
  filled: {
    neutral: "border-transparent bg-foreground text-background",
    info: "border-transparent bg-feedback-info-foreground text-on-feedback",
    success: "border-transparent bg-feedback-success-foreground text-on-feedback",
    warning: "border-transparent bg-feedback-warning-foreground text-on-feedback",
    danger: "border-transparent bg-feedback-danger-foreground text-on-feedback",
  },
  outline: {
    neutral: "border-muted bg-transparent text-foreground",
    info: "border-feedback-info-border bg-transparent text-feedback-info-foreground",
    success: "border-feedback-success-border bg-transparent text-feedback-success-foreground",
    warning: "border-feedback-warning-border bg-transparent text-feedback-warning-foreground",
    danger: "border-feedback-danger-border bg-transparent text-feedback-danger-foreground",
  },
} as const satisfies Record<PillVariant, Record<Tone, string>>;

const TONE = { neutral: "", info: "", success: "", warning: "", danger: "" } as const satisfies Record<
  Tone,
  string
>;
const VARIANT = { tinted: "", filled: "", outline: "" } as const satisfies Record<PillVariant, string>;

const SIZE = {
  sm: "px-2.5 py-0.5 text-caption",
  md: "px-[var(--reddb-spatial-inset-sm)] py-1 text-body",
} as const;

export const pill = tv({
  base: "inline-flex items-center gap-1.5 rounded-full border leading-tight whitespace-nowrap",
  variants: { tone: TONE, variant: VARIANT, size: SIZE },
  compoundVariants: [
    ...(Object.entries(APPEARANCE) as [PillVariant, Record<Tone, string>][]).flatMap(([variant, tones]) =>
      (Object.entries(tones) as [Tone, string][]).map(([tone, className]) => ({
        variant,
        tone,
        class: className,
      })),
    ),
  ],
  defaultVariants: { tone: "neutral", variant: "tinted", size: "md" },
}, typeRoleMerge);

/**
 * The dismiss affordance, styled to inherit the Pill's own colour. The glyph
 * stays small, but its hit area is the target floor centred on it (`hitArea`,
 * ADR 0054): 24px under a fine pointer (WCAG 2.2 SC 2.5.8), 44px under a
 * coarse one (ADR 0022). Its rest, hover,
 * pressed and focus states are the quiet-control contract the component wraps
 * it in (wave 6A).
 */
export const pillDismiss = tv({
  base: [
    "relative -me-1 inline-flex items-center justify-center rounded-full border border-transparent bg-transparent p-0.5 leading-tight",
    hitArea({ axis: "both" }),
  ].join(" "),
}, typeRoleMerge);

export type PillVariants = VariantProps<typeof pill>;
export type PillSize = keyof typeof SIZE;

export const PILL_SIZES = Object.keys(SIZE) as readonly PillSize[];
