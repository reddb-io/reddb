import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { hexViewerSpec } from "./hex-viewer.spec-recipe";

/** The row height on the Density row roles: `xs` (default) a code line, up to `lg` on row-sm. */
export type HexViewerSize = "xs" | "sm" | "md" | "lg";

// The panel, the heading row, the body inset, the rows and their muted columns are
// the Spec's (hex-viewer.spec.json). The web adds the max-content grid, which keeps
// each column at its padded width so a narrow pane scrolls sideways, the relaxed
// heading line, and each size's row role as the row's line height, so a byte row is
// exactly that tall; the Spec's minimum is the same role.
export const hexViewer = tv({
  extend: hexViewerSpec,
  slots: {
    table: "min-w-max leading-relaxed",
    header: "grid-cols-[max-content_max-content_max-content] whitespace-pre",
    row: "grid-cols-[max-content_max-content_max-content] whitespace-pre hover:bg-state-hover",
  },
  variants: {
    size: {
      xs: { row: "leading-[var(--reddb-spatial-row-code)]" },
      sm: { row: "leading-[var(--reddb-spatial-row-2xs)]" },
      md: { row: "leading-[var(--reddb-spatial-row-xs)]" },
      lg: { row: "leading-[var(--reddb-spatial-row-sm)]" },
    },
  },
}, typeRoleMerge);

export type HexViewerVariants = VariantProps<typeof hexViewer>;
