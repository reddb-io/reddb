// Appearance of the native Select before hydration and without JavaScript.

import { selectSpec } from "./select.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const select = tv({
  // The Spec owns the row, the edge, the radius and every size's height
  // floor and inline inset; the web keeps the fill, the editable type role
  // and the states.
  extend: selectSpec,
  base: [
    "cursor-pointer [&[multiple]]:h-auto",
    "bg-background",
    "text-foreground transition-none hover:bg-state-hover",
    "focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
    "aria-invalid:border-feedback-danger-border",
    "disabled:cursor-not-allowed disabled:opacity-50",
  ].join(" "),
  variants: {
    // The same eight steps as Button, so a field and the action beside it
    // share one control height at every Density stop. The component calls it
    // `size` too; the native attribute is reached as `htmlSize`.
    size: {
      "3xs": "h-[var(--reddb-spatial-control-height-3xs)] text-editable-sm",
      "2xs": "h-[var(--reddb-spatial-control-height-2xs)] text-editable-sm",
      xs: "h-[var(--reddb-spatial-control-height-xs)] text-editable-sm",
      sm: "h-[var(--reddb-spatial-control-height-sm)] text-editable-sm",
      md: "h-[var(--reddb-spatial-control-height-md)] text-editable-md",
      lg: "h-[var(--reddb-spatial-control-height-lg)] text-editable-lg",
      xl: "h-[var(--reddb-spatial-control-height-xl)] text-editable-lg",
      "2xl": "h-[var(--reddb-spatial-control-height-2xl)] text-editable-lg",
    },
  },
  defaultVariants: { size: "md" },
}, typeRoleMerge);

export type SelectVariants = VariantProps<typeof select>;
export type SelectSize = NonNullable<SelectVariants["size"]>;
/** How a Select sets its chosen value: `default`, or `strong` (bold) for the row's subject. */
export type SelectEmphasis = NonNullable<SelectVariants["emphasis"]>;

/**
 * A data series whose copy ink sets an option that names a kind (an HTTP
 * method): `series-1` to `series-6`, or `series-highlight`, as Badge's `series`.
 */
export type SelectSeries = Exclude<NonNullable<SelectVariants["series"]>, "none">;

/**
 * The Spec's copy ink for an option's series, for the enhanced trigger's value
 * and the option rows. Unset returns no class.
 */
export function selectSeriesClass(series?: SelectSeries): string {
  return selectSpec.variants.series[series ?? "none"];
}

/**
 * The Spec's weight for an emphasis, for the enhanced trigger, which draws
 * its own frame and takes only the type.
 */
export function selectEmphasisClass(emphasis: SelectEmphasis = "default"): string {
  return selectSpec.variants.emphasis[emphasis];
}
