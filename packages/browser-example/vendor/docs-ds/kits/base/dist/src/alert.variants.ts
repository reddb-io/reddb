// Alert's public appearance seam consumes DS-owned Feedback Roles only. The
// Theme may remap their Brand materials without changing these names or the
// component contract. Meaning is `tone`, the shared vocabulary:
// each Feedback Role draws its copy on its tinted surface,
// and neutral is ink on the muted surface.
import { ALERT_SPEC_SIZE_OPTIONS, alertSpec } from "./alert.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";
import { TONES, type Tone } from "./tone";

/** Every tone an Alert accepts: the shared vocabulary. */
export const ALERT_TONES = TONES;
export type AlertTone = Tone;

/** Every size an Alert accepts, each relative to Density. `md` is the default. */
export const ALERT_SIZES = ALERT_SPEC_SIZE_OPTIONS;
export type AlertSize = (typeof ALERT_SIZES)[number];

/** Each tone's surface, edge and ink: Alert's, which Notification shares. */
export const ALERT_TONE_CLASSES: Record<Tone, string> = {
  neutral: "border-transparent bg-muted text-foreground",
  info: "border-feedback-info-border bg-feedback-info-surface text-feedback-info-foreground",
  success: "border-feedback-success-border bg-feedback-success-surface text-feedback-success-foreground",
  warning: "border-feedback-warning-border bg-feedback-warning-surface text-feedback-warning-foreground",
  danger: "border-feedback-danger-border bg-feedback-danger-surface text-feedback-danger-foreground",
};

// A glyph a caller sets beside the message (`Icon size="text"`) follows the
// size's type role.
const glyph = (role: "caption" | "label" | "body") =>
  `[--reddb-glyph-size:var(--reddb-type-${role}-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-${role}-glyph-gap)]`;

export const alert = tv({
  // The Spec owns the radius, the edge and each size's inset and type role;
  // the web keeps the tone and the glyph pairing.
  extend: alertSpec,
  variants: {
    tone: ALERT_TONE_CLASSES,
    size: { xs: glyph("caption"), sm: glyph("label"), md: glyph("body"), lg: glyph("body") },
  },
  defaultVariants: { tone: "neutral", size: "md" },
}, typeRoleMerge);

export type AlertVariants = VariantProps<typeof alert>;
