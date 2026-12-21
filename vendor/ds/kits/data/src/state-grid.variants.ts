import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import { STATE_GRID_SPEC_SIZE_OPTIONS, stateGridSpec } from "./state-grid.spec-recipe";

/** A StateGrid's four sizes, each relative to Density: the cell's inset and rhythm. */
export const STATE_GRID_SIZES = STATE_GRID_SPEC_SIZE_OPTIONS;
export type StateGridSize = (typeof STATE_GRID_SIZES)[number];

// The cell's frame, inset, rhythm and type are the Spec's (state-grid.spec.json).
// What stays here is the web's own: the list reset, each cell spanning three rows
// of the grid's subgrid so titles, states and descriptions line up across a row,
// and the selected cell's wash and outline.
export const stateGrid = tv({
  extend: stateGridSpec,
  slots: {
    root: "wrap-break-word",
    grid: "m-0 list-none p-0",
    item: "row-span-3 grid min-w-0 grid-rows-subgrid",
    cell: "row-span-3 grid-rows-subgrid text-start",
    title: "m-0 wrap-break-word",
    description: "m-0 wrap-break-word",
    selected: "bg-state-selected font-medium outline-2 outline-offset-2 outline-foreground",
  },
}, typeRoleMerge);

export type StateGridVariants = VariantProps<typeof stateGrid>;
