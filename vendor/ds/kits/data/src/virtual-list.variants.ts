import { tv } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import type { VirtualListUnit } from "./core/contracts/virtuallist";
import { VIRTUAL_LIST_SPEC_SIZE_OPTIONS, virtualListSpec } from "./virtual-list.spec-recipe";

/** A VirtualList's four sizes, each relative to Density: the Density role one row unit is. */
export type VirtualListSize = "xs" | "sm" | "md" | "lg";
/** The VirtualList sizes, smallest first. */
export const VIRTUAL_LIST_SIZES: readonly VirtualListSize[] = VIRTUAL_LIST_SPEC_SIZE_OPTIONS;

/** The row unit each size takes: `md`, the default, is the md control. */
export const VIRTUAL_LIST_SIZE_UNIT: Readonly<Record<VirtualListSize, VirtualListUnit>> = {
  xs: "row-xs",
  sm: "row-sm",
  md: "control-height-md",
  lg: "control-height-lg",
};

/** The row unit a list draws: `unit` when given, the only way to `row-2xs`; otherwise the size's. */
export function virtualListUnit(size: VirtualListSize | undefined, unit: VirtualListUnit | undefined): VirtualListUnit {
  return unit ?? VIRTUAL_LIST_SIZE_UNIT[size ?? "md"];
}

/**
 * The region's frame, the row's clipping and the empty message are the Spec
 * (virtual-list.spec.json). The web adds the scroll region itself, the unit probe,
 * the refresh indicator and the scroll shadow's caster.
 */
export const virtualList = tv({
  extend: virtualListSpec,
  slots: {
    root: "relative overflow-auto overscroll-contain bg-background focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus [overflow-anchor:none]",
    probe: "pointer-events-none invisible absolute h-[var(--reddb-spatial-control-height-md)] w-px",
    list: "m-0 list-none p-0",
    row: "box-border",
    empty: "m-0",
    // A zero-height sticky band: the refresh indicator floats over the first
    // row without moving the virtual rows.
    status: "pointer-events-none sticky top-0 z-[var(--reddb-layer-sticky)] flex h-0 justify-end overflow-visible",
    indicator: "m-[var(--reddb-spatial-gap-sm)] rounded-sm bg-background",
    // The region's top edge as a sticky header's: a zero-height band, and above
    // it, out of view, a strip whose scroll shadow falls over the rows below.
    shade: "pointer-events-none sticky top-0 z-[var(--reddb-layer-sticky)] block h-0 overflow-visible",
    caster: "reddb-scroll-shadow absolute inset-x-0 bottom-0 h-2",
  },
}, typeRoleMerge);
