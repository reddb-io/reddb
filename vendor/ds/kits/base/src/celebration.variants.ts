import { celebrationSpec } from "./celebration.spec-recipe";
import { tv, type VariantProps } from "./tv";

// The root's layout and the overlay's overflow are the Spec's
// (celebration.spec.json). Positioning, the ring and the sparks are the web's.
export const celebration = tv({
  extend: celebrationSpec,
  slots: {
    root: "relative isolate",
    overlay: "pointer-events-none absolute inset-0 z-[1]",
    ring: "pointer-events-none absolute inset-0 rounded-lg border-2",
    spark: "pointer-events-none absolute left-1/2 top-1/2 rounded-full",
  },
  variants: {
    tone: {
      neutral: { ring: "border-primary" },
      info: { ring: "border-feedback-info-border" },
      success: { ring: "border-feedback-success-border" },
      warning: { ring: "border-feedback-warning-border" },
      danger: { ring: "border-feedback-danger-border" },
    },
    sparkColor: {
      primary: { spark: "bg-primary" },
      success: { spark: "bg-feedback-success-fill" },
      info: { spark: "bg-feedback-info-fill" },
      warning: { spark: "bg-feedback-warning-fill" },
    },
  },
  defaultVariants: {
    tone: "success",
    sparkColor: "primary",
  },
});

export type CelebrationVariants = VariantProps<typeof celebration>;
