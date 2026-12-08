// Alert's public appearance seam consumes DS-owned Feedback Roles only. The
// Theme may remap their Brand materials without changing these names or the
// component contract (ADR 0009). Meaning is `tone`, the shared vocabulary
// (ADR 0026): each Feedback Role draws its copy on its tinted surface (ADR
// 0023), and neutral is ink on the muted surface.
import { tv, type VariantProps } from "tailwind-variants";
import { typeRoleMerge } from "./type-roles";
import { TONES, type Tone } from "./tone";

/** Every tone an Alert accepts: the shared vocabulary. */
export const ALERT_TONES = TONES;
export type AlertTone = Tone;

const TONE: Record<Tone, string> = {
  neutral: "border-transparent bg-muted text-foreground",
  info: "border-feedback-info-border bg-feedback-info-surface text-feedback-info-foreground",
  success: "border-feedback-success-border bg-feedback-success-surface text-feedback-success-foreground",
  warning: "border-feedback-warning-border bg-feedback-warning-surface text-feedback-warning-foreground",
  danger: "border-feedback-danger-border bg-feedback-danger-surface text-feedback-danger-foreground",
};

export const alert = tv({
  base: [
    "rounded-md border",
    "px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-sm)]",
    "text-body",
    // A glyph a caller sets beside the message (`Icon size="text"`) follows
    // the body role (ADR 0054).
    "[--reddb-glyph-size:var(--reddb-type-body-glyph-size)] [--reddb-glyph-gap:var(--reddb-type-body-glyph-gap)]",
  ].join(" "),
  variants: { tone: TONE },
  defaultVariants: { tone: "neutral" },
}, typeRoleMerge);

export type AlertVariants = VariantProps<typeof alert>;
