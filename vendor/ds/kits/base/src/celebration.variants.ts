import { tv, type VariantProps } from "./tv";

export const celebration = tv({
  slots: {
    root: "relative isolate inline-flex items-center justify-center",
    overlay: "pointer-events-none absolute inset-0 z-[1] overflow-visible",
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
