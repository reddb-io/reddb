import { tv, type VariantProps } from "./tv";
import { dialog } from "./dialog.variants";

/** Dialog appearance narrowed for a focused destructive decision. */
export const alertDialog = tv({
  base: [dialog(), "max-w-md"].join(" "),
});

/** Token-backed arrangement for the canonical decision controls; the Dialog Spec's root gap spaces it from the body. */
export const alertDialogActions = tv({
  base: "flex flex-wrap justify-end gap-[var(--reddb-spatial-gap-md)]",
});

export type AlertDialogVariants = VariantProps<typeof alertDialog>;
