// The frame's parts, their layout and the `surface` axis are the Spec's
// (viz-frame.spec.json). The web adds the margin resets, the stage gap, the
// truncation notice and the `compact` axis.
import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { vizFrameSpec } from "./viz-frame.spec-recipe";

export const vizFrame = tv(
  {
    extend: vizFrameSpec,
    slots: {
      title: "m-0",
      subtitle: "m-0",
      stage: "gap-[var(--reddb-spatial-gap-sm)]",
      notice:
        "flex flex-row items-center justify-between gap-[var(--reddb-spatial-gap-sm)] px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-gap-sm)] rounded-md bg-elevation-sunken-surface text-caption text-ink-muted",
    },
    variants: {
      compact: { true: {}, false: {} },
    },
    // A compound variant resolves after every axis, the Spec's included, so a
    // compact frame keeps its tighter padding and gap whatever its surface.
    compoundVariants: [
      {
        compact: true,
        class: {
          root: "gap-[var(--reddb-spatial-gap-sm)] p-[var(--reddb-spatial-inset-sm)] rounded-lg [--reddb-composition-inset:0px]",
          header: "items-center gap-[var(--reddb-spatial-gap-sm)]",
          title: "text-label font-medium leading-tight truncate",
          stage: "flex-1 min-h-0",
        },
      },
    ],
    defaultVariants: {
      compact: false,
    },
  },
  typeRoleMerge,
);

export type VizFrameVariants = VariantProps<typeof vizFrame>;
export type VizFrameSurface = NonNullable<VizFrameVariants["surface"]>;
