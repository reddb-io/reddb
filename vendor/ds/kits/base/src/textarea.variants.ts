// Textarea's public appearance seam. The native multiline behavior stays in
// the element; consumers can extend this appearance without copying it.

import { textareaSpec } from "./textarea.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const textarea = tv({
  // The Spec owns the edge, the radius, the inline and block insets and the
  // lg control height floor; the web keeps the fill, the editable type role,
  // the vertical resize handle and the states.
  extend: textareaSpec,
  base: [
    "resize-y bg-background",
    "text-editable-md placeholder:text-ink-muted",
    "focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
    "aria-invalid:border-feedback-danger-border",
    "disabled:cursor-not-allowed disabled:opacity-50",
  ].join(" "),
}, typeRoleMerge);

export type TextareaVariants = VariantProps<typeof textarea>;
