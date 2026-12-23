import { skeletonSpec } from "./skeleton.spec-recipe";
import { tv, type VariantProps } from "./tv";

// The Spec holds the text line, the rectangle and the circle on the muted
// surface; the web keeps the circle's fixed size and each silhouette's grid.
const SHAPE = {
  text: "",
  rectangle: "",
  circle: "aspect-square size-12",
  table: "grid w-full overflow-hidden",
  kpi: "grid w-full overflow-hidden",
  bar: "grid w-full overflow-hidden",
  column: "grid w-full overflow-hidden",
  combo: "grid w-full overflow-hidden",
  line: "grid w-full overflow-hidden",
  area: "grid w-full overflow-hidden",
  pie: "aspect-square w-full max-w-[calc(var(--reddb-spatial-control-height-md)*8)]",
  donut: "aspect-square w-full max-w-[calc(var(--reddb-spatial-control-height-md)*8)]",
  radial: "aspect-square w-full max-w-[calc(var(--reddb-spatial-control-height-md)*8)]",
  candlestick: "grid w-full overflow-hidden",
  scatter: "grid w-full overflow-hidden",
  heatmap: "grid w-full overflow-hidden",
  graph: "grid w-full overflow-hidden",
  list: "grid w-full overflow-hidden",
  document: "grid w-full overflow-hidden",
  card: "grid w-full overflow-hidden",
  detail: "grid w-full overflow-hidden",
} as const;

export const skeleton = tv({
  extend: skeletonSpec,
  base: "relative min-w-0",
  variants: {
    shape: SHAPE,
    animated: { true: "motion-safe:animate-pulse reddb-activity-loop motion-reduce:opacity-75", false: "" },
    // A definite parent bounds it here; an open page is measured by fillSkeleton.
    fill: { true: "h-full", false: "" },
  },
  defaultVariants: { shape: "text", animated: true, fill: false },
});

export type SkeletonVariants = VariantProps<typeof skeleton>;
export type SkeletonShape = NonNullable<SkeletonVariants["shape"]>;
export const SKELETON_SHAPES = Object.keys(SHAPE) as readonly SkeletonShape[];
