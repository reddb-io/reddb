// The Spec (divider.spec.json) owns the hairline, its muted fill, and the
// labelled row: a caption between two rules. The web adds the rule's outer
// margin and a vertical rule's stretch, which the Spec's vocabulary does not
// carry. The stretch stays off the Spec: GPUI's `h_full` against an
// auto-height row collapses the rule, where its `self_stretch` fills it.
import { DIVIDER_SPEC_ORIENTATION_OPTIONS, dividerSpec } from "./divider.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const DIVIDER_ORIENTATIONS = DIVIDER_SPEC_ORIENTATION_OPTIONS;
export type DividerOrientation = (typeof DIVIDER_ORIENTATIONS)[number];

export const divider = tv({
  extend: dividerSpec,
  slots: {
    root: "",
    rule: "",
    label: "",
  },
  variants: {
    orientation: {
      horizontal: { root: "my-[var(--reddb-spatial-gap-sm)]" },
      vertical: { root: "mx-[var(--reddb-spatial-gap-sm)] h-full self-stretch" },
    },
  },
}, typeRoleMerge);

export type DividerVariants = VariantProps<typeof divider>;
