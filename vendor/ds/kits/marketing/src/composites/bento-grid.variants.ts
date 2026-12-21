import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { bentoGridSpec } from "./bento-grid.spec-recipe";

/**
 * A bento grid answers to its own width, never the window's.
 *
 * The list is Base GridList's three-column track, which steps intrinsically on
 * the list's width: one column below the `lg` container size (32rem), two
 * below `3xl` (48rem), three from there. A span may only claim columns that
 * exist, so the spans step at exactly those sizes, read from a size container
 * the grid wraps itself in (a list cannot query its own width):
 *   - `wide` spans two columns once there are two;
 *   - `tall` spans two rows once there are three columns;
 *   - `featured` does both.
 * The wrapper takes its parent's inline size, as the list itself does.
 *
 * The Spec (bento-grid.spec.json) owns the geometry and the `size` scale: the
 * gap between tiles and each tile's inset.
 */
export const bentoGrid = tv({
  extend: bentoGridSpec,
  slots: {
    frame: "@container/bento-grid",
    root: "list-none auto-rows-fr",
  },
  defaultVariants: { size: "md" },
});

export const bentoGridItem = tv({
  base: "min-w-0",
  variants: {
    size: {
      standard: "",
      wide: "@lg/bento-grid:col-span-2",
      tall: "@3xl/bento-grid:row-span-2",
      featured: "@lg/bento-grid:col-span-2 @3xl/bento-grid:row-span-2",
    },
  },
  defaultVariants: { size: "standard" },
});

export type BentoGridVariants = VariantProps<typeof bentoGrid>;
export type BentoGridItemVariants = VariantProps<typeof bentoGridItem>;
export type BentoGridItemSize = NonNullable<BentoGridItemVariants["size"]>;
export const BENTO_GRID_ITEM_SIZES = ["standard", "wide", "tall", "featured"] as const;
