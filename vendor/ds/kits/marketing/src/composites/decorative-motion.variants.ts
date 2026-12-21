import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

export const visualAura = tv({
  slots: {
    root: "isolate [--reddb-composition-indicator-z:-10]",
    glow: [
      "pointer-events-none rounded-full p-[var(--reddb-spatial-inset-lg)] opacity-40 blur-xl",
      "motion-safe:animate-pulse reddb-motion-loop",
    ].join(" "),
    content: "relative z-0 inline-flex",
  },
  variants: {
    // Which colour role paints the glow. It is a decorative emphasis — the
    // accent, the quiet surface or ink — never a tone: `tone` is the semantic
    // vocabulary, and the accent is not one of its values.
    glow: {
      primary: { glow: "bg-primary" },
      muted: { glow: "bg-muted" },
      foreground: { glow: "bg-foreground" },
    },
  },
  defaultVariants: { glow: "primary" },
});

export const textRotate = tv({
  slots: {
    root: "inline-block align-baseline",
    viewport: "inline-grid align-baseline",
    phrase: [
      "col-start-1 row-start-1",
      "motion-safe:animate-[spin_var(--reddb-duration-normal)_ease-out_1]",
      "motion-reduce:transform-none",
    ].join(" "),
  },
});

export type VisualAuraVariants = VariantProps<typeof visualAura>;
export type VisualAuraGlow = NonNullable<VisualAuraVariants["glow"]>;
export const VISUAL_AURA_GLOWS = ["primary", "muted", "foreground"] as const satisfies readonly VisualAuraGlow[];
export type TextRotateVariants = VariantProps<typeof textRotate>;
