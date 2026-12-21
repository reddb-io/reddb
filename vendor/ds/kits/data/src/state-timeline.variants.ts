import { tv } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import { STATE_TIMELINE_SPEC_SIZE_OPTIONS, stateTimelineSpec } from "./state-timeline.spec-recipe";

/** A StateTimeline's four sizes, each relative to Density: the track's height in control steps. */
export type StateTimelineSize = "xs" | "sm" | "md" | "lg";
export const STATE_TIMELINE_SIZES: readonly StateTimelineSize[] = STATE_TIMELINE_SPEC_SIZE_OPTIONS;

/** The track's height for a size, or `rowHeight` pixels when no size is set. */
export function stateTimelineTrackHeight(size: StateTimelineSize | undefined, rowHeight: number): string {
  return size ? `var(--reddb-spatial-control-height-${size})` : `${rowHeight}px`;
}

/**
 * The rows' type, the track's surface and rounding and the segments' type are the
 * Spec (state-timeline.spec.json). The web adds the row's columns, the rows'
 * spacing, the segments' inset and padding, and the shared cursor.
 */
export const stateTimeline = tv({
  extend: stateTimelineSpec,
  slots: {
    root: "relative m-0 gap-1.5",
    row: "grid grid-cols-[minmax(88px,132px)_1fr]",
    label: "",
    track: "relative",
    segment: "absolute inset-y-0.5 flex px-1.5 transition-opacity duration-[var(--reddb-motion-press-duration)]",
    name: "truncate",
    cursor: "pointer-events-none absolute inset-y-0 w-px bg-foreground/70",
  },
}, typeRoleMerge);
