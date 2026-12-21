import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { STATUS_BREAKDOWN_SPEC_SIZE_OPTIONS, statusBreakdownSpec } from "./status-breakdown.spec-recipe";

/** A StatusBreakdown's four sizes, each relative to Density; `sm` is the default. */
export const STATUS_BREAKDOWN_SIZES = STATUS_BREAKDOWN_SPEC_SIZE_OPTIONS;
export type StatusBreakdownSize = (typeof STATUS_BREAKDOWN_SIZES)[number];

// The Spec (status-breakdown.spec.json) owns the heading, the total, the
// track's edge and fill, the legend's rhythm and each size's entry height and
// type role. The web keeps the track's thickness, the segments' seams and
// motion, the swatch and the pressed outline of a filter.
export const statusBreakdown = tv({
  extend: statusBreakdownSpec,
  slots: {
    root: "wrap-break-word",
    heading: "m-0",
    track: "h-[var(--reddb-spatial-gap-md)]",
    segment: "h-full min-w-0 border-e border-background transition-[transform,flex-grow] duration-[var(--reddb-motion-slide-duration)] ease-[var(--reddb-spring-gentle)] last:border-e-0",
    list: "m-0 [&>li]:min-w-0 [&>li]:max-w-full list-none gap-y-[var(--reddb-spatial-gap-sm)] p-0",
    item: "max-w-full [&>span]:min-w-0 transition-[transform,scale] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] active:scale-[var(--reddb-motion-press-scale)] reddb-press-reach aria-pressed:font-medium aria-pressed:outline-2 aria-pressed:outline-foreground",
    swatch: "size-[var(--reddb-spatial-gap-sm)] shrink-0 rounded-full",
    empty: "m-0",
  },
  defaultVariants: { size: "sm" },
}, typeRoleMerge);

export type StatusBreakdownVariants = VariantProps<typeof statusBreakdown>;
