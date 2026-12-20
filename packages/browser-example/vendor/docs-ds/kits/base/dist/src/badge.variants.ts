// Badge's public appearance seam: what a status means (`tone`) and
// how strongly it is drawn (`variant`, its emphasis axis) are two axes.
//
// Every tone resolves to its Feedback Role exactly as it does on Alert, Card
// and Button, through pairs the Foundation's contrast contract measures:
//   - tinted: the role's copy on its tinted message surface;
//   - filled: `on-feedback` ink on the role's text-grade stop — a tone chip;
//   - outline: the role's copy inside its border, on whatever ground it sits;
//   - neutral: the role's copy on the muted surface, so a row of statuses
//     shares one quiet fill and only the ink differs;
//   - text: the role's copy alone, no fill, edge or inline inset — a status
//     that reads as coloured text.
// A series replaces the tone's colour at the same emphasis. Every emphasis
// that sets series copy on a quiet ground (tinted, neutral, text) uses the
// series text role, which holds 4.5:1 where the bare hue is only a mark colour.
// Neutral is ink on the muted surface, ink as a fill, or ink in a muted edge.
// No tone fills with the Brand red: red on a status is danger (DESIGN.md).
import { badgeSpec } from "./badge.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";
import type { Tone } from "./tone";

/** How strongly a Badge's tone is drawn — its emphasis axis. */
export const BADGE_VARIANTS = ["tinted", "filled", "outline", "neutral", "text"] as const;
export type BadgeVariant = (typeof BADGE_VARIANTS)[number];

/**
 * A Badge's eight sizes, on the control scale: each is the control height of
 * its name, relative to Density, so a Badge sits level with a control of the
 * same size. `2xs`, the default, is the compact chip (16px at Tiny); `3xs` an
 * inline tag; `xs` and up sit beside controls. The Spec owns their geometry.
 */
export const BADGE_SIZES = ["3xs", "2xs", "xs", "sm", "md", "lg", "xl", "2xl"] as const;
export type BadgeSize = (typeof BADGE_SIZES)[number];

/**
 * A categorical colour from the six data-series roles, or the Highlight (the
 * Brand house red, at most once per view), for a Badge that names a kind
 * rather than a status: an HTTP method, a language, a region. It replaces the
 * tone's colour at the same emphasis; the text still carries the meaning.
 */
export const BADGE_SERIES = [
  "series-1",
  "series-2",
  "series-3",
  "series-4",
  "series-5",
  "series-6",
  "series-highlight",
] as const;
export type BadgeSeries = (typeof BADGE_SERIES)[number];

// Written out whole so the class scanner finds every one.
const SERIES_APPEARANCE = {
  "series-1": {
    tinted: "border-transparent bg-series-1/15 text-series-1-text",
    filled: "border-transparent bg-series-1 text-background",
    outline: "border-series-1 bg-transparent text-series-1",
    neutral: "border-transparent bg-muted text-series-1-text",
    text: "border-transparent bg-transparent text-series-1-text",
  },
  "series-2": {
    tinted: "border-transparent bg-series-2/15 text-series-2-text",
    filled: "border-transparent bg-series-2 text-background",
    outline: "border-series-2 bg-transparent text-series-2",
    neutral: "border-transparent bg-muted text-series-2-text",
    text: "border-transparent bg-transparent text-series-2-text",
  },
  "series-3": {
    tinted: "border-transparent bg-series-3/15 text-series-3-text",
    filled: "border-transparent bg-series-3 text-background",
    outline: "border-series-3 bg-transparent text-series-3",
    neutral: "border-transparent bg-muted text-series-3-text",
    text: "border-transparent bg-transparent text-series-3-text",
  },
  "series-4": {
    tinted: "border-transparent bg-series-4/15 text-series-4-text",
    filled: "border-transparent bg-series-4 text-background",
    outline: "border-series-4 bg-transparent text-series-4",
    neutral: "border-transparent bg-muted text-series-4-text",
    text: "border-transparent bg-transparent text-series-4-text",
  },
  "series-5": {
    tinted: "border-transparent bg-series-5/15 text-series-5-text",
    filled: "border-transparent bg-series-5 text-background",
    outline: "border-series-5 bg-transparent text-series-5",
    neutral: "border-transparent bg-muted text-series-5-text",
    text: "border-transparent bg-transparent text-series-5-text",
  },
  "series-6": {
    tinted: "border-transparent bg-series-6/15 text-series-6-text",
    filled: "border-transparent bg-series-6 text-background",
    outline: "border-series-6 bg-transparent text-series-6",
    neutral: "border-transparent bg-muted text-series-6-text",
    text: "border-transparent bg-transparent text-series-6-text",
  },
  "series-highlight": {
    tinted: "border-transparent bg-series-highlight/15 text-series-highlight-text",
    filled: "border-transparent bg-series-highlight text-background",
    outline: "border-series-highlight bg-transparent text-series-highlight",
    neutral: "border-transparent bg-muted text-series-highlight-text",
    text: "border-transparent bg-transparent text-series-highlight-text",
  },
} as const satisfies Record<BadgeSeries, Record<BadgeVariant, string>>;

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
  neutral: {
    neutral: "border-transparent bg-muted text-foreground",
    info: "border-transparent bg-muted text-feedback-info-foreground",
    success: "border-transparent bg-muted text-feedback-success-foreground",
    warning: "border-transparent bg-muted text-feedback-warning-foreground",
    danger: "border-transparent bg-muted text-feedback-danger-foreground",
  },
  text: {
    neutral: "border-transparent bg-transparent text-foreground",
    info: "border-transparent bg-transparent text-feedback-info-foreground",
    success: "border-transparent bg-transparent text-feedback-success-foreground",
    warning: "border-transparent bg-transparent text-feedback-warning-foreground",
    danger: "border-transparent bg-transparent text-feedback-danger-foreground",
  },
} as const satisfies Record<BadgeVariant, Record<Tone, string>>;

const TONE = { neutral: "", info: "", success: "", warning: "", danger: "" } as const satisfies Record<
  Tone,
  string
>;

export const badge = tv({
  // The Spec owns the row, the glyph pairing, the edge, the radius, the type
  // role and every size's height and inline padding; the web keeps the line
  // tight and the label on one line.
  extend: badgeSpec,
  base: "leading-tight whitespace-nowrap",
  variants: {
    tone: TONE,
    // The Spec owns each emphasis's geometry (`text` drops the inset); the
    // colours are the compound pairs below.
    series: Object.fromEntries(BADGE_SERIES.map((name) => [name, ""])) as Record<BadgeSeries, string>,
    // The code family, for a label read as a token: an HTTP method, a status code.
    mono: { true: "font-code", false: "" },
    // A small mono Badge inside a quiet region (Tiny, Application): a tag, on
    // the tag role (the Brand mono at 500, 10px at Tiny). Badge.svelte sets it.
    tag: {
      true: "text-tag",
      false: "",
    },
  },
  compoundVariants: [
    ...(Object.entries(APPEARANCE) as [BadgeVariant, Record<Tone, string>][]).flatMap(([variant, tones]) =>
      (Object.entries(tones) as [Tone, string][]).map(([tone, className]) => ({
        variant,
        tone,
        class: className,
      })),
    ),
    // A series wins over the tone: it is listed after the tone pairs, and its
    // classes set the same edge, fill and ink.
    ...BADGE_SERIES.flatMap((series) =>
      (Object.entries(SERIES_APPEARANCE[series]) as [BadgeVariant, string][]).map(([variant, className]) => ({
        series,
        variant,
        class: className,
      })),
    ),
    // A tag is a pill (a method beside a request's name), the series pill
    // the rest of a quiet tool uses; listed last, so it wins over each size's radius.
    { tag: true, class: "rounded-full" },
  ],
  defaultVariants: { tone: "neutral", variant: "tinted", size: "2xs", tag: false },
}, typeRoleMerge);

export type BadgeVariants = VariantProps<typeof badge>;
export type BadgeTone = Tone;
