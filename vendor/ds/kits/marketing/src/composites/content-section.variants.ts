import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { contentSectionSpec } from "./content-section.spec-recipe";

/**
 * Token-backed marketing content flow; appearance axes always remain inherited.
 *
 * The Spec (content-section.spec.json) owns the geometry and the `size`
 * scale: a section owns its block inset and the rhythm between its parts,
 * the layout tier between its heading, its body and its actions. Its heading
 * reads in the Theme's title role (`heading` at `xs`, `display` at `lg`) and
 * its description in the body role, so the Marketing Theme's scale enlarges
 * every section built on it. The web adds the page ground and the measure.
 */
export const contentSection = tv(
  {
    extend: contentSectionSpec,
    slots: {
      root: "bg-background",
      eyebrow: "m-0",
      title: "m-0",
      description: "m-0 max-w-prose",
    },
  },
  typeRoleMerge,
);

export type ContentSectionVariants = VariantProps<typeof contentSection>;
