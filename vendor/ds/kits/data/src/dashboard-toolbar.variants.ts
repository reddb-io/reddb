import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { dashboardToolbarSpec } from "./dashboard-toolbar.spec-recipe";

// A pill or action never drops under the pointer target floor, whatever its size.
const floor = (height: string) => `min-h-[max(var(--reddb-spatial-control-height-${height}),var(--reddb-spatial-target-min))]`;

/**
 * The Spec (dashboard-toolbar.spec.json) owns the strip, its groups, pills and
 * each size's geometry. The web adds the box sizing bundled consumers may lack,
 * the width caps that let a row wrap, and the pointer floor. Slotted actions
 * keep their own recipes.
 */
export const dashboardToolbar = tv({
  extend: dashboardToolbarSpec,
  slots: {
    root: "box-border",
    identity: "max-w-full",
    facets: "max-w-full",
    actions: "max-w-full",
    group: "box-border max-w-full",
    live: "",
    action: "border-0 text-caption leading-tight",
  },
  variants: {
    size: {
      xs: { live: floor("xs"), action: floor("xs") },
      sm: { live: floor("sm"), action: floor("sm") },
      md: { live: floor("md"), action: [floor("md"), "text-label"] },
      lg: { live: floor("lg"), action: [floor("lg"), "text-label"] },
    },
  },
  defaultVariants: { size: "sm" },
}, typeRoleMerge);

export type DashboardToolbarVariants = VariantProps<typeof dashboardToolbar>;
export type DashboardToolbarSize = NonNullable<DashboardToolbarVariants["size"]>;
