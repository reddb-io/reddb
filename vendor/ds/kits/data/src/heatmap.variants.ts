import { tv } from "@reddb-io/design-system/base/recipes";
import { HEATMAP_SPEC_SIZE_OPTIONS, heatmapSpec } from "./heatmap.spec-recipe";

/** A Heatmap's four sizes, each relative to Density: the calendar's height in md controls. */
export type HeatmapSize = "xs" | "sm" | "md" | "lg";
/** The Heatmap sizes, smallest first. */
export const HEATMAP_SIZES: readonly HeatmapSize[] = HEATMAP_SPEC_SIZE_OPTIONS;

/** The calendar's height per size, in md controls: `md`, the default, is today's five. */
export const HEATMAP_SIZE_ROWS: Readonly<Record<HeatmapSize, number>> = { xs: 3, sm: 4, md: 5, lg: 7 };

/** The figure's frame is the Spec's (heatmap.spec.json); the calendar is LayerChart's. */
export const heatmap = tv({ extend: heatmapSpec, base: "" });
