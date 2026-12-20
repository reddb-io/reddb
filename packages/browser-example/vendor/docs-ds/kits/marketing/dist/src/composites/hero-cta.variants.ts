import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { heroCtaSpec } from "./hero-cta.spec-recipe";

/**
 * A hero's directional action. The Spec (hero-cta.spec.json) owns its four
 * sizes on the control heights; Base Button draws it at the matching size.
 */
export const heroCta = tv({ extend: heroCtaSpec });

/** The Base Button size each HeroCta size renders. */
export const HERO_CTA_BUTTON_SIZE = { xs: "sm", sm: "md", md: "lg", lg: "xl" } as const;

export type HeroCtaVariants = VariantProps<typeof heroCta>;
