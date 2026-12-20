import { tv, type VariantProps } from "tailwind-variants";
import { QUIET_HOVER, QUIET_PRESSED } from "./quiet-control.variants";

/**
 * Minimize, maximize and close for a desktop window that draws its own title bar.
 * The buttons fill the bar's height and sit flush with the window edge; close
 * turns to the danger fill on hover, as every desktop does.
 */
export const windowControls = tv({
  slots: {
    root: "flex h-full shrink-0 items-stretch self-stretch",
    button: [
      "inline-flex h-full min-h-[var(--reddb-spatial-control-height-md)] w-[var(--reddb-spatial-control-height-lg)] items-center justify-center",
      "border-0 bg-transparent p-0 text-ink-muted cursor-default",
      `hover:text-foreground ${QUIET_HOVER} ${QUIET_PRESSED}`,
      "focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
    ],
    close: "hover:bg-feedback-danger-fill hover:text-feedback-danger-on-fill active:bg-feedback-danger-fill-active",
    glyph: "size-[var(--reddb-spatial-icon-size-md)] shrink-0",
  },
});

export type WindowControlsVariants = VariantProps<typeof windowControls>;
