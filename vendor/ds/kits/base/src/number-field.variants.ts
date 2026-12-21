import { numberFieldSpec } from "./number-field.spec-recipe";
import { tv, type VariantProps } from "./tv";

export const numberField = tv({
  // The Spec owns the row's alignment and gap, the field's centred tabular
  // figures and each step's square, uninset face; the web keeps the grid's
  // three tracks, the hidden native spinner and the square aspect.
  extend: numberFieldSpec,
  slots: {
    root: "grid-cols-[auto_minmax(0,1fr)_auto]",
    input: "[appearance:textfield] [&::-webkit-inner-spin-button]:appearance-none [&::-webkit-outer-spin-button]:appearance-none",
    step: "aspect-square",
  },
});
export type NumberFieldVariants = VariantProps<typeof numberField>;
