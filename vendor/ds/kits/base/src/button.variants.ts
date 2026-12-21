// Button's public appearance seam.
//
// Every class lives in these `tv()` contracts so a consumer can extend the
// canonical appearance without forking the element behavior. Colours resolve
// through Theme/Color Scheme roles and spatial values through Density roles;
// this module owns no appearance-axis selection or raw value.

import { buttonSpec } from "./button.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { QUIET_HOVER, QUIET_OPEN, QUIET_PRESSED } from "./quiet-control.variants";
import type { Tone } from "./tone";
import { typeRoleMerge } from "./type-roles";

// The three emphases, their fill, edge and ink at rest are the Spec's
// (button.spec.json). What each adds here is the web's: the sheen and what it
// does under a pointer.
const VARIANT = {
  /** The affirmative action of a view — at most one per view. */
  primary: "reddb-sheen",
  /** Everything else that is still an action: outlined, not filled. */
  secondary: "reddb-sheen hover:border-foreground hover:bg-state-hover",
  /**
   * A compact command with a quiet body ("+ Collection", "Copy", "Save"): the
   * faintest fill and the subtle edge at rest, the control edge and the hover
   * fill under a pointer. The quiet default for a small Button (quiet-defaults).
   */
  soft: `hover:border-control-edge hover:bg-state-hover ${QUIET_PRESSED} ${QUIET_OPEN}`,
  /**
   * An action that should not compete for attention. It is the quiet-control
   * contract (quiet-control.variants.ts, wave 6A): transparent at rest, the
   * quiet fill on hover, the stronger one pressed or holding a popup open.
   */
  ghost: `hover:text-foreground ${QUIET_HOVER} ${QUIET_PRESSED} ${QUIET_OPEN}`,
  /**
   * The quietest action, a bare label for dense inline actions (an xs "Copy" or
   * "+ add"): no fill and no edge at rest or under a pointer, only a minimal
   * inline inset. Hover and press strengthen the ink alone and the label does
   * not move; focus keeps the ring and the hit area keeps the target floor.
   */
  text: "hover:text-foreground active:text-foreground aria-expanded:text-foreground hover:translate-y-0 active:scale-100",
} as const;

// What the action means: the shared tone vocabulary, resolved by
// the compound variants below onto each Feedback Role's materials.
const TONE = {
  neutral: "",
  info: "",
  success: "",
  warning: "",
  danger: "",
} as const satisfies Record<Tone, string>;

// A control owns a minimum rhythm, not a fixed text box: long labels and
// enlarged text may add lines without clipping or widening their container.
// Each size's control height, inset, type role and glyph pairing are the
// Spec's; the web tightens the line so a wrapped label stays compact.
const SIZE = {
  "3xs": "font-medium leading-tight",
  "2xs": "font-medium leading-tight",
  xs: "font-medium leading-tight",
  sm: "font-medium leading-tight",
  md: "leading-tight",
  lg: "leading-tight",
  xl: "leading-tight",
  "2xl": "leading-tight",
} as const;

const BLOCK = {
  /** Fills its column — a form's submit, a drawer's confirm, a mobile action. */
  true: "w-full",
  /** The default: as wide as what it says. */
  false: "",
} as const;

export const button = tv({
  // The Spec owns the row, its centring, the glyph pairing (label, or caption
  // at the small size), the radius, the label role and the medium weight.
  extend: buttonSpec,
  base: [
    // Every Button reserves its 1px edge, so one given a variant outside the
    // vocabulary keeps its size instead of losing the edge the Spec's three
    // variants draw.
    "border border-transparent",
    // A label wraps between words, and inside a word only when that word alone
    // is wider than the space the Button can have (PR 655's 200% text). Unlike
    // `overflow-wrap: anywhere`, `break-word` leaves the Button's min-content at
    // its longest word, so a row that cannot fit wraps or overflows instead of
    // squeezing every label to a letter. A caller that truncates a label adds
    // `min-w-0` to let the Button shrink (wave 1).
    "h-auto max-w-full whitespace-normal wrap-break-word",
    // Never narrower than the target floor: a glyph-only or one-digit
    // Button is as tall as its control height, which a coarse pointer raises to
    // 44px, and its padding alone left it 38px wide.
    "min-w-[var(--reddb-spatial-target-min)]",
    // Tactile geometric response: animates transform & shadow on the
    // compositor without ever interpolating colours, preserving AA contrast on
    // immediate state and Color Scheme switches.
    "transition-[transform,translate,scale,box-shadow] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] hover:translate-y-[var(--reddb-motion-hover-lift)] reddb-lift-reach active:translate-y-0 active:scale-[var(--reddb-motion-press-scale)] reddb-press-reach",
    // No colour transition (quiet-control.variants.ts): states and a Color
    // Scheme switch land at full contrast at once.
    // One ink focus ring for every variant and tone: 2px, offset
    // 2px, so the pixels around it are the ground and never the Button's fill.
    "focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
    "disabled:pointer-events-none disabled:opacity-50",
    "aria-disabled:pointer-events-none aria-disabled:opacity-50",
  ].join(" "),
  // Size comes first, so the text emphasis's minimal inset wins over each size's.
  variants: { size: SIZE, variant: VARIANT, tone: TONE, block: BLOCK },
  // Each tone keeps the variant's hierarchy: primary fills with the role's
  // fill material under its on-fill label, secondary outlines in the role's
  // border, ghost carries only the role's ink. A danger primary is therefore a
  // filled destructive action, deeper than the accent in both Color Schemes
  // and distinct from its secondary and ghost forms.
  //
  // A tone ghost keeps its role's tinted surface as its quiet fill, hovered and
  // pressed (wave 6A): the role's copy on the neutral ink fill drops to
  // 3.66:1 (danger) and 3.71:1 (info) on the dark overlay, where a danger
  // ghost sits in a Dialog, while the contract holds it on its own surface.
  //
  // A filled Button never hovers with an opacity (wave 6A): every filled
  // emphasis swaps to its opaque active material — `primary-active` for the
  // accent, `feedback-<tone>-fill-active` for a tone — which the contrast
  // contract pairs with the label, so the ground never shows through.
  compoundVariants: [
    {
      // Hovered, pressed or holding a popup open, the accent fills with the
      // opaque `primary-active` role, which the contrast contract pairs with
      // `on-primary` (wave 5A). The old opacity hover let the ground show
      // through: a SpeedDial trigger held open on Marketing dark fell to 4.44:1.
      tone: "neutral",
      variant: "primary",
      class: "hover:bg-primary-active active:bg-primary-active aria-expanded:bg-primary-active",
    },
    {
      tone: "danger",
      variant: "primary",
      class: "bg-feedback-danger-fill text-feedback-danger-on-fill hover:bg-feedback-danger-fill-active active:bg-feedback-danger-fill-active aria-expanded:bg-feedback-danger-fill-active",
    },
    {
      tone: "danger",
      variant: "secondary",
      class: "border-feedback-danger-border text-feedback-danger-foreground hover:border-feedback-danger-foreground hover:bg-feedback-danger-surface",
    },
    {
      tone: "danger",
      variant: "ghost",
      class: "text-feedback-danger-foreground hover:text-feedback-danger-foreground hover:bg-feedback-danger-surface active:bg-feedback-danger-surface",
    },
    {
      tone: "success",
      variant: "primary",
      class: "bg-feedback-success-fill text-feedback-success-on-fill hover:bg-feedback-success-fill-active active:bg-feedback-success-fill-active aria-expanded:bg-feedback-success-fill-active",
    },
    {
      tone: "success",
      variant: "secondary",
      class: "border-feedback-success-border text-feedback-success-foreground hover:border-feedback-success-foreground hover:bg-feedback-success-surface",
    },
    {
      tone: "success",
      variant: "ghost",
      class: "text-feedback-success-foreground hover:text-feedback-success-foreground hover:bg-feedback-success-surface active:bg-feedback-success-surface",
    },
    {
      tone: "warning",
      variant: "primary",
      class: "bg-feedback-warning-fill text-feedback-warning-on-fill hover:bg-feedback-warning-fill-active active:bg-feedback-warning-fill-active aria-expanded:bg-feedback-warning-fill-active",
    },
    {
      tone: "warning",
      variant: "secondary",
      class: "border-feedback-warning-border text-feedback-warning-foreground hover:border-feedback-warning-foreground hover:bg-feedback-warning-surface",
    },
    {
      tone: "warning",
      variant: "ghost",
      class: "text-feedback-warning-foreground hover:text-feedback-warning-foreground hover:bg-feedback-warning-surface active:bg-feedback-warning-surface",
    },
    {
      tone: "info",
      variant: "primary",
      class: "bg-feedback-info-fill text-feedback-info-on-fill hover:bg-feedback-info-fill-active active:bg-feedback-info-fill-active aria-expanded:bg-feedback-info-fill-active",
    },
    {
      tone: "info",
      variant: "secondary",
      class: "border-feedback-info-border text-feedback-info-foreground hover:border-feedback-info-foreground hover:bg-feedback-info-surface",
    },
    {
      tone: "info",
      variant: "ghost",
      class: "text-feedback-info-foreground hover:text-feedback-info-foreground hover:bg-feedback-info-surface active:bg-feedback-info-surface",
    },
    // A tone soft command sits on its role's surface and finds its edge on hover.
    { tone: "danger", variant: "soft", class: "border-transparent bg-feedback-danger-surface text-feedback-danger-foreground hover:border-feedback-danger-border hover:bg-feedback-danger-surface" },
    { tone: "success", variant: "soft", class: "border-transparent bg-feedback-success-surface text-feedback-success-foreground hover:border-feedback-success-border hover:bg-feedback-success-surface" },
    { tone: "warning", variant: "soft", class: "border-transparent bg-feedback-warning-surface text-feedback-warning-foreground hover:border-feedback-warning-border hover:bg-feedback-warning-surface" },
    { tone: "info", variant: "soft", class: "border-transparent bg-feedback-info-surface text-feedback-info-foreground hover:border-feedback-info-border hover:bg-feedback-info-surface" },
    // A tone text action carries only the role's ink, hovered and pressed too.
    { tone: "danger", variant: "text", class: "text-feedback-danger-foreground hover:text-feedback-danger-foreground active:text-feedback-danger-foreground" },
    { tone: "success", variant: "text", class: "text-feedback-success-foreground hover:text-feedback-success-foreground active:text-feedback-success-foreground" },
    { tone: "warning", variant: "text", class: "text-feedback-warning-foreground hover:text-feedback-warning-foreground active:text-feedback-warning-foreground" },
    { tone: "info", variant: "text", class: "text-feedback-info-foreground hover:text-feedback-info-foreground active:text-feedback-info-foreground" },
  ],
  defaultVariants: { variant: "secondary", tone: "neutral", size: "md", block: false },
}, typeRoleMerge);

/**
 * Merged over a Button that is a tab, a menu, nav or rail item, or a segment:
 * it stays where it is under a pointer, so a row of them never jumps away
 * from the one being reached for. It still squashes when pressed, and keeps
 * the press's hit reach. Only Buttons, IconButtons and interactive Cards lift.
 * `reddb-lift-none` displaces `reddb-lift-reach` in the shared merger
 * (type-roles.ts), so the still control gets no hover hit area below it.
 */
export const BUTTON_STILL = "hover:translate-none reddb-lift-none";

/**
 * The loading indicator, inheriting the Button variant's current colour. It
 * sits beside the label, so it takes the label's glyph size, the
 * size a leading `Icon size="text"` takes: the two match at every Density
 * stop and type scale.
 */
export const buttonSpinner = tv({
  slots: {
    root: "shrink-0 motion-safe:animate-spin reddb-activity-loop motion-reduce:animate-pulse",
    track: "fill-none stroke-current opacity-25",
    head: "fill-none stroke-current",
  },
  variants: {
    size: Object.fromEntries(Object.keys(SIZE).map(size => [size, { root: "size-[var(--reddb-glyph-size)]" }])) as Record<keyof typeof SIZE, { root: string }>,
  },
  defaultVariants: { size: "md" },
});

/**
 * The check a `done` Button leads with, in the spinner's or icon's place. It
 * pops in place on the motion level's pop spring, bouncing visibly at
 * expressive and playful, while its stroke draws from the corner. Calm and
 * reduced motion settle in 0ms, so the check simply appears.
 */
export const buttonDone = tv({
  base: [
    "size-[var(--reddb-glyph-size)] shrink-0",
    "motion-safe:animate-[reddb-pop_calc(var(--reddb-motion-pop-duration)*var(--reddb-motion-tempo,1))_var(--reddb-motion-pop)_both,reddb-check-draw_calc(var(--reddb-motion-pop-duration)*var(--reddb-motion-tempo,1))_ease-out_both]",
  ].join(" "),
});

export type ButtonVariants = VariantProps<typeof button>;
export type ButtonVariant = NonNullable<ButtonVariants["variant"]>;
export type ButtonTone = NonNullable<ButtonVariants["tone"]>;
export type ButtonSize = NonNullable<ButtonVariants["size"]>;

// Enumerated from the maps so documentation and local extensions can inspect
// the same closed vocabulary the component accepts without restating it.
export const BUTTON_VARIANTS = Object.keys(VARIANT) as readonly ButtonVariant[];
export const BUTTON_TONES = Object.keys(TONE) as readonly ButtonTone[];
export const BUTTON_SIZES = Object.keys(SIZE) as readonly ButtonSize[];
