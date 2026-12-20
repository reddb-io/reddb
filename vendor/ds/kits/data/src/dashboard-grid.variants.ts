import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { dashboardGridSpec } from "./dashboard-grid.spec-recipe";

// The Spec (dashboard-grid.spec.json) owns the grid and each size's gutter. The
// web adds the container-query tracks (`dashboardTracks`) and, when dense, takes
// the nested chart chrome inset away.
export const dashboardGrid = tv({
  extend: dashboardGridSpec,
  variants: {
    dense: { true: "[--reddb-composition-inset:0px]", false: "" },
  },
  defaultVariants: { size: "sm", dense: false },
});

export type DashboardGridVariants = VariantProps<typeof dashboardGrid>;
export type DashboardGridSize = NonNullable<VariantProps<typeof dashboardGridSpec>["size"]>;

/** A grid's size: its own, else `xs` when dense (the wallboard gutter), else `sm`. */
export function dashboardGridSize(size: DashboardGridSize | undefined, dense: boolean): DashboardGridSize {
  return size ?? (dense ? "xs" : "sm");
}
