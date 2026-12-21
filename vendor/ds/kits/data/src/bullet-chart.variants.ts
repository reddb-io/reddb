import { tv } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import { BULLET_CHART_SPEC_SIZE_OPTIONS, bulletChartSpec } from "./bullet-chart.spec-recipe";

/** A BulletChart's four sizes, each relative to Density: the track's height in control steps. */
export type BulletChartSize = "xs" | "sm" | "md" | "lg";
export const BULLET_CHART_SIZES: readonly BulletChartSize[] = BULLET_CHART_SPEC_SIZE_OPTIONS;

/**
 * The rows' type and the track's height, surface and rounding are the Spec
 * (bullet-chart.spec.json). The web adds the row's columns and spacing, the
 * range layers, the value bar, the target marker and their motion.
 */
export const bulletChart = tv({
  extend: bulletChartSpec,
  slots: {
    root: "relative m-0 gap-2.5",
    row: "grid min-w-0 grid-cols-[minmax(100px,150px)_1fr_72px] items-center gap-2.5 transition-opacity duration-[var(--reddb-motion-press-duration)]",
    heading: "flex min-w-0 flex-col",
    label: "",
    subtitle: "",
    track: "relative",
    outerRange: "absolute inset-y-0 left-0 bg-foreground/8",
    middleRange: "absolute inset-y-0 left-0 bg-foreground/12",
    innerRange: "absolute inset-y-0 left-0 bg-foreground/18",
    bar: "absolute top-1.5 bottom-1.5 left-0 rounded-r-sm transition-[width] duration-[var(--reddb-motion-slide-duration)] ease-[var(--reddb-spring-gentle)]",
    target: "absolute top-0.5 bottom-0.5 w-0.5 rounded-full bg-foreground",
    value: "",
  },
}, typeRoleMerge);
