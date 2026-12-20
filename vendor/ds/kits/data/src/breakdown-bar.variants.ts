import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { BREAKDOWN_BAR_SPEC_SIZE_OPTIONS, breakdownBarSpec } from "./breakdown-bar.spec-recipe";

/** A BreakdownBar's four sizes, each relative to Density; `sm` is the default. */
export const BREAKDOWN_BAR_SIZES = BREAKDOWN_BAR_SPEC_SIZE_OPTIONS;
export type BreakdownBarSize = (typeof BREAKDOWN_BAR_SIZES)[number];

// The Spec (breakdown-bar.spec.json) owns the bar's and each group's height,
// the legend's rhythm, the type roles and the muted amount. The web keeps the
// segments' seams, the swatch and the pressed group's underline.
export const breakdownBar = tv({
  extend: breakdownBarSpec,
  slots: {
    segment: "min-w-0 border-e border-background last:border-e-0",
    legend: "gap-y-[var(--reddb-spatial-gap-sm)]",
    group: "border-b-2 border-transparent aria-pressed:border-foreground",
    swatch: "size-[var(--reddb-spatial-gap-md)] shrink-0 rounded-full",
    clear: "underline",
    empty: "m-0 self-center text-caption text-ink-muted",
  },
  defaultVariants: { size: "sm" },
}, typeRoleMerge);

export type BreakdownBarVariants = VariantProps<typeof breakdownBar>;
