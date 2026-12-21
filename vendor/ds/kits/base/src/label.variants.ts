// Label's token-only appearance seam. Association stays native through `for`.
// The Spec owns the label type role and the foreground ink.
import { labelSpec } from "./label.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const label = tv({
  extend: labelSpec,
}, typeRoleMerge);

export type LabelVariants = VariantProps<typeof label>;
