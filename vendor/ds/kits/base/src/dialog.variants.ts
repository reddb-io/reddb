import { dialogSpec } from "./dialog.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

/**
 * The Dialog's parts from its Spec: the overlay surface and its `lg` rhythm, the
 * heading group, the body and the actions at the end. The surface becomes a column
 * only while open, so a closed `dialog` keeps the user agent's `display: none`.
 */
export const dialogParts = tv({ extend: dialogSpec }, typeRoleMerge);

/** Token-only modal surface appearance; behavior remains in Dialog.svelte. */
export const dialog = tv({
  base: [
    dialogParts().root(),
    // The open surface is a column, on which the Spec's `lg` gap spaces its parts.
    "open:flex open:flex-col",
    "m-auto w-full shadow-elevation-overlay",
    "focus:outline-hidden",
    "backdrop:bg-scrim/60",
    // Entrance and exit (presence) belong to the Tokens Layer's motion rules.
  ].join(" "),
  variants: {
    size: {
      sm: "max-w-sm",
      md: "max-w-lg",
      lg: "max-w-2xl",
      xl: "max-w-[var(--reddb-container-wide)]",
    },
  },
  defaultVariants: { size: "md" },
});

/** The standard close control, pinned to the surface's top trailing corner. */
export const dialogClose = tv({
  base: "absolute top-[var(--reddb-spatial-inset-sm)] right-[var(--reddb-spatial-inset-sm)] w-[var(--reddb-spatial-control-height-sm)] px-0",
});

export type DialogVariants = VariantProps<typeof dialog>;
export type DialogSize = NonNullable<DialogVariants["size"]>;
export const DIALOG_SIZES = ["sm", "md", "lg", "xl"] as const satisfies readonly DialogSize[];
