import { alertDialogSpec } from "./alert-dialog.spec-recipe";
import { dialogFrame } from "./dialog.variants";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

/** Dialog appearance narrowed for a focused destructive decision. */
export const alertDialog = tv({
  // The Spec owns Dialog's surface, edge, radius, rhythm and body copy; the web
  // keeps Dialog's modal frame and the narrower `md` measure.
  extend: alertDialogSpec,
  base: [dialogFrame, "max-w-md"].join(" "),
}, typeRoleMerge);

/** Token-backed arrangement for the canonical decision controls; the Dialog Spec's root gap spaces it from the body. */
export const alertDialogActions = tv({
  base: "flex flex-wrap justify-end gap-[var(--reddb-spatial-gap-md)]",
});

export type AlertDialogVariants = VariantProps<typeof alertDialog>;
