import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { heroSectionSpec } from "./hero-section.spec-recipe";

/**
 * Token-only appearance for the canonical marketing hero story.
 *
 * The Spec (hero-section.spec.json) owns the geometry and the `size` scale:
 * the section's block inset, the rhythm between its parts and the headline
 * role. The headline, lede and captions take the Theme's type roles, so the
 * Marketing Theme's display role does the enlarging, against the section's
 * own width rather than the window's. The web adds the measure and the
 * eyebrow's accent ink.
 */
export const heroSection = tv(
  {
    extend: heroSectionSpec,
    slots: {
      root: "@container/hero-section",
      content: "mx-auto max-w-4xl",
      eyebrow: "m-0 text-primary-text",
      headline: "m-0",
      lede: "m-0",
      trust: "m-0",
    },
  },
  typeRoleMerge,
);

export type HeroSectionVariants = VariantProps<typeof heroSection>;
