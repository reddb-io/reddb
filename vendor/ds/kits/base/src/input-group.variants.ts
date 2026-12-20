// InputGroup's public appearance seam. The Spec owns the row, the size's
// height floor and the field that takes the rest of it; the web adds the
// classes that join each part to its neighbours. Every part keeps its own
// frame and height, so the row stays level with a peer control of the same
// size, and neighbours share one edge.

import { inputGroupSpec } from "./input-group.spec-recipe";
import { INPUT_GROUP_SIZES, type InputGroupSize } from "./core/input-group";
import { tv, type VariantProps } from "./tv";

export const inputGroup = tv({
  extend: inputGroupSpec,
  slots: {
    root: "",
    // A Select leads the row: its trailing corners meet the field.
    addon: "relative w-auto shrink-0 rounded-r-none focus-visible:z-[var(--reddb-layer-raised)] aria-expanded:z-[var(--reddb-layer-raised)] hover:z-[var(--reddb-layer-raised)]",
    // The field squares each side that has a neighbour and overlaps the one before it.
    field: "relative w-auto not-first:-ml-px not-first:rounded-l-none not-last:rounded-r-none focus-visible:z-[var(--reddb-layer-raised)] hover:z-[var(--reddb-layer-raised)]",
    // A Button ends the row: its leading corners meet the field.
    action: "relative shrink-0 not-first:-ml-px not-first:rounded-l-none not-last:rounded-r-none focus-visible:z-[var(--reddb-layer-raised)] hover:z-[var(--reddb-layer-raised)]",
  },
  variants: {
    size: {
      // Button stops at `sm`; at `xs` the action takes the field's height.
      xs: { action: "h-[var(--reddb-spatial-control-height-xs)]" },
      sm: {},
      md: {},
      lg: {},
    },
  },
  defaultVariants: { size: "md" },
});

export { INPUT_GROUP_SIZES, type InputGroupSize };
export type InputGroupVariants = VariantProps<typeof inputGroup>;
