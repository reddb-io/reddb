// A target's hit area comes from the target floor (ADR 0022, ADR 0054):
// `--reddb-spatial-target-min` is 24px under a fine pointer and 44px under a
// coarse one, at every Density. `hitArea` widens a small control to it with a
// positioned pseudo-element centred on the visible control, so the control
// keeps its look and a finger or cursor still finds it. Never size a hit area
// from `control-height-*`.
import { tv, type VariantProps } from "tailwind-variants";

export const hitArea = tv({
  base: "relative before:absolute before:left-1/2 before:top-1/2 before:-translate-x-1/2 before:-translate-y-1/2 before:content-['']",
  variants: {
    axis: {
      /** Both dimensions reach the floor: a glyph-only or dismiss control. */
      both: "before:h-full before:min-h-[var(--reddb-spatial-target-min)] before:w-full before:min-w-[var(--reddb-spatial-target-min)]",
      /** Only the block size: an inline link whose width is its words. */
      block: "before:h-[var(--reddb-spatial-target-min)] before:w-full",
    },
  },
  defaultVariants: { axis: "both" },
});

export type HitAreaVariants = VariantProps<typeof hitArea>;
