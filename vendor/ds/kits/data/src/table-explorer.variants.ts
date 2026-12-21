import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { tableExplorerSpec } from "./table-explorer.spec-recipe";

/** The result table's size, which also sets the chrome's inline inset. */
export type TableExplorerSize = "xs" | "sm" | "md" | "lg";

// The chrome's planes, rules, insets and type, and the table's Code family, are the
// Spec's (table-explorer.spec.json). The web adds what a page layout needs: the
// root fills its region on the canvas, the bars keep their height while the grid
// scrolls, and the filter fields share the row in columns of at least 12rem.
export const tableExplorer = tv({
  extend: tableExplorerSpec,
  slots: {
    root: "h-full min-h-0 bg-background",
    toolbar: "shrink-0",
    filters: "max-h-[25%] shrink-0 overflow-auto grid-cols-[repeat(auto-fit,minmax(min(100%,12rem),1fr))]",
    footer: "m-0 shrink-0",
  },
}, typeRoleMerge);

export type TableExplorerVariants = VariantProps<typeof tableExplorer>;
