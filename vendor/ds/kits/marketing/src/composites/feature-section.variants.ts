import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { featureSectionSpec } from "./feature-section.spec-recipe";

/**
 * The Spec (feature-section.spec.json) owns the pairing's geometry and the
 * `size` scale: the gap between media and story, and between body and
 * actions. The web adds the layout switch: the media and the story sit side
 * by side once the section is wide enough for both, measured on the section
 * itself rather than the window: the `3xl` container step (48rem). Below it
 * they stack, media first for `start` and story first for `end`.
 */
export const featureSection = tv({
  extend: featureSectionSpec,
  slots: {
    root: "@container/feature-section",
    layout: "min-w-0",
  },
  variants: {
    mediaSide: {
      start: { layout: "@3xl/feature-section:flex-row" },
      end: { layout: "flex-col-reverse @3xl/feature-section:flex-row-reverse" },
    },
  },
});

export type FeatureSectionVariants = VariantProps<typeof featureSection>;
export type FeatureSectionMediaSide = NonNullable<FeatureSectionVariants["mediaSide"]>;
export const FEATURE_SECTION_MEDIA_SIDES = ["start", "end"] as const;
