import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import { pageHeadingSpec } from "./page-heading.spec-recipe";

// The Spec owns the row, its gap, the sunken plane's rule under it and the
// slots' type roles and inks. The identity column takes a `container-xs`
// (20rem) basis, so the actions wrap below the title before the title is
// squeezed into a word-per-line strip on a phone. The page title is the
// Theme's `title` role, through the Base Heading: its own weight, never one
// this file chose.
export const pageHeading = tv({
  extend: pageHeadingSpec,
  slots: {
    root: "",
    identity: "",
    context: "",
    title: "",
    // The prose measure, which the Spec's vocabulary does not carry.
    description: "max-w-prose",
    actions: "",
  },
}, typeRoleMerge);

export type PageHeadingVariants = VariantProps<typeof pageHeading>;
