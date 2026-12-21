import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import { tierSpec } from "./tier.spec-recipe";

/**
 * Token-only appearance for one pricing tier. The Spec (tier.spec.json) owns
 * the card's inset, radius, edge and rhythm, the stack's gap and every type
 * role, so the Marketing Theme's larger scale enlarges a tier without the tier
 * choosing a size.
 *
 * The featured tier is the offer group's one emphasis: its edge is
 * the 2px accent indicator the DS reserves for emphasis, never a ring, so it
 * cannot be read as focus, and only it carries the primary action.
 */
export const tier = tv({
  extend: tierSpec,
  slots: {
    root: "",
    eyebrow: "m-0 uppercase text-primary-text",
    name: "m-0",
    price: "m-0",
    features: "m-0 list-disc pl-[var(--reddb-spatial-inset-lg)]",
    action: "mt-auto",
    footnote: "m-0",
  },
  // After the Spec's `featured` edge colour: the width is the renderer's.
  compoundVariants: [{ featured: true, class: { root: "border-2" } }],
}, typeRoleMerge);

export type TierVariants = VariantProps<typeof tier>;
