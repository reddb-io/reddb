import { tv } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import { SPARKLINE_SPEC_SIZE_OPTIONS, sparklineSpec } from "./sparkline.spec-recipe";

/** A Sparkline's four sizes, from its Spec: the drawing's height in md controls. */
export const SPARKLINE_SIZES = SPARKLINE_SPEC_SIZE_OPTIONS;
export type SparklineSize = (typeof SPARKLINE_SIZES)[number];

/** The drawing's height for each size, in md control rows of the current Density. */
export const SPARKLINE_ROWS: Record<SparklineSize, number> = { xs: 1, sm: 1.25, md: 1.5, lg: 2 };

/**
 * The figure is the Spec (sparkline.spec.json). The web adds the drawing's box and the
 * marks over it: the dashed reference line, the latest observation's dot, and the
 * crosshair and dot under the pointer.
 */
const sparklineFigure = tv({ extend: sparklineSpec, base: "" }, typeRoleMerge);

export const sparkline = tv({
  slots: {
    root: sparklineFigure(),
    drawing: "relative",
    reference: "pointer-events-none absolute inset-x-0 border-t border-dashed border-ink-muted/60",
    endpoint: "pointer-events-none absolute size-2 -translate-x-1/2 -translate-y-1/2 rounded-full border border-background",
    crosshair: "pointer-events-none absolute top-0 bottom-0 w-px bg-foreground/30",
    dot: "pointer-events-none absolute size-2.5 -translate-x-1/2 -translate-y-1/2 rounded-full border-2 border-background shadow-sm",
  },
}, typeRoleMerge);
