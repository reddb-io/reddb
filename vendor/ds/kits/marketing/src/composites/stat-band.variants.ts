import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import { statBandSpec } from "./stat-band.spec-recipe";

/**
 * Token-only appearance for a compact band of proof claims.
 *
 * The Spec (stat-band.spec.json) owns the geometry and the `size` scale: the
 * band's block inset and the gap between claims, or a grid cell's inset, and
 * the metric's type role. The metric reads in the Theme's title role (the
 * heading role inside a dense grid cell) and the claim in the caption role.
 *
 * The band is its own size container: its columns step on its own width, so a
 * band in a narrow column or a frame keeps one claim per readable cell. Three
 * claims share a row from the `xl` container step (36rem), four from `3xl`
 * (48rem). The web adds the band's ground and rules.
 */
export const statBand = tv({
  extend: statBandSpec,
  slots: {
    root: "@container/stat-band",
    list: "",
    item: "",
    claim: "m-0",
  },
  variants: {
    layout: {
      band: {
        root: "border-y border-muted bg-muted",
      },
      grid: {
        root: "border border-muted bg-muted",
        list: "gap-px",
        item: "bg-background",
      },
    },
    columns: {
      2: { list: "grid-cols-2" },
      3: { list: "grid-cols-1 @xl/stat-band:grid-cols-3" },
      4: { list: "grid-cols-2 @3xl/stat-band:grid-cols-4" },
    },
  },
  defaultVariants: {
    layout: "band",
    columns: 3,
    size: "md",
  },
}, typeRoleMerge);

export type StatBandVariants = VariantProps<typeof statBand>;
