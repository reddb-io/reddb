// Notification is one card: the title and an optional description, which
// make the announcement, and the dismiss control beside them inside the card.
// The Spec owns the geometry and type roles; the tone colours the card as
// Alert's does, and Button keeps owning focus and control appearance.
import { ALERT_TONE_CLASSES } from "./alert.variants";
import { notificationSpec } from "./notification.spec-recipe";
import type { Tone } from "./tone";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const notification = tv({
  extend: notificationSpec,
  // At most the `sm` container wide, the card holding its dismiss control.
  slots: { root: "max-w-sm" },
  variants: {
    // The card wears Alert's tone. A description takes the tone's foreground
    // on a toned card, so it never reads as neutral grey on a coloured
    // ground, and `ink-muted` on the neutral one.
    tone: {
      neutral: { root: ALERT_TONE_CLASSES.neutral, description: "text-ink-muted" },
      info: { root: ALERT_TONE_CLASSES.info, description: "text-feedback-info-foreground" },
      success: { root: ALERT_TONE_CLASSES.success, description: "text-feedback-success-foreground" },
      warning: { root: ALERT_TONE_CLASSES.warning, description: "text-feedback-warning-foreground" },
      danger: { root: ALERT_TONE_CLASSES.danger, description: "text-feedback-danger-foreground" },
    } satisfies Record<Tone, { root: string; description: string }>,
  },
  defaultVariants: { tone: "neutral" },
}, typeRoleMerge);

export type NotificationVariants = VariantProps<typeof notification>;
