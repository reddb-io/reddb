import type { SkeletonShape } from "../../skeleton.variants";
import type { SkeletonRows } from "../skeleton";

/** Shared loading geometry; neither native adapter fetches data or starts timers. */
export interface SkeletonContract {
  /** Basic geometry or a content silhouette. Defaults to text. */
  shape?: SkeletonShape;
  /** Optional name when this skeleton owns the loading announcement. Leave children decorative when a parent owns aria-busy. */
  label?: string;
  /** Placeholder rows in table, list and heatmap shapes: an integer from 1 to 20, 5 by default. `fill` takes the space left instead: a bounded parent's height or, on a scrolling page, everything down to its end; table, list, document and detail repeat and fade out there. */
  rows?: SkeletonRows;
  /** Placeholder columns in table and heatmap shapes. Integer from 1 to 12; defaults to 4 in a table and 12 in a heatmap. */
  columns?: number;
  /** Enable the opacity pulse. Defaults to true; reduced-motion preferences always stop animation. */
  animated?: boolean;
}
