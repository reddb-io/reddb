import { popoverSpec } from "./popover.spec-recipe";
import { tv, type VariantProps } from "./tv";

/**
 * Token-only anchored surface appearance; positioning and focus remain in Popover.svelte.
 * Its width never exceeds the space the positioner reports beside the anchor
 * (bits-ui and Base UI each publish it), so a surface opened beside a rail on
 * a phone narrows instead of running past the viewport and scrolling the page.
 */
export const popover = tv({
  // The Spec owns the panel: the overlay surface and edge, the lg radius and
  // the md inset. The web keeps its layer, width, overlay ink, shadow and fade.
  extend: popoverSpec,
  base: [
    "z-[var(--reddb-layer-dropdown)] w-80 max-w-[min(var(--container-sm),var(--bits-floating-available-width,var(--available-width,100vw)))] text-elevation-overlay-foreground shadow-elevation-overlay",
    "outline-hidden",
    "motion-safe:transition-opacity motion-reduce:transition-none",
  ].join(" "),
});

export type PopoverVariants = VariantProps<typeof popover>;

/**
 * The stacking layer of an anchored surface's positioned wrapper.
 * A floating surface is positioned by a wrapper, so its layer belongs there: a
 * z-index on the static surface inside does not stack, and a sticky header or
 * a raised region would paint over the open menu.
 */
export const floatingLayer = tv({
  base: "",
  variants: {
    layer: {
      dropdown: "z-[var(--reddb-layer-dropdown)]",
      tooltip: "z-[var(--reddb-layer-tooltip)]",
    },
  },
  defaultVariants: { layer: "dropdown" },
});
