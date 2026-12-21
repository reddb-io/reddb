import { tooltipSpec } from "./tooltip.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

/** Token-only supplemental content appearance; behavior remains in Tooltip.svelte. */
export const tooltip = tv({
  // The Spec owns the hint surface: one caption line on a control-height-sm band
  // with inset padding at the sides, the overlay surface, edge and md radius.
  // The web keeps its layer, the single line, the overlay shadow and the fade.
  extend: tooltipSpec,
  base: [
    "z-[var(--reddb-layer-tooltip)] whitespace-nowrap shadow-elevation-overlay",
    "motion-safe:transition-opacity motion-reduce:transition-none",
  ].join(" "),
}, typeRoleMerge);

export type TooltipVariants = VariantProps<typeof tooltip>;
