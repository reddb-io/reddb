import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { treeViewSpec, TREE_VIEW_SPEC_SIZE_OPTIONS } from "./tree-view.spec-recipe";

// The row's geometry is the Spec's (tree-view.spec.json): a flex row on a
// row-height role per size, edge to edge, so the web list and GPUI's
// virtualized list share one pitch. Depth indentation, state colours and the
// row's inner layout belong to the web.
export const treeView = tv({
  extend: treeViewSpec,
  slots: {
    root: "m-0 grid list-none p-0 text-body text-foreground",
    row: "cursor-default rounded-sm hover:bg-state-hover focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus aria-selected:bg-state-selected aria-selected:font-medium",
    content: "flex min-w-0 flex-1 items-center gap-[var(--reddb-spatial-gap-sm)]",
  },
}, typeRoleMerge);

export type TreeViewVariants = VariantProps<typeof treeView>;
/** A TreeView row size: `2xs`, `xs` or `sm` (the default) on the row-height roles, or `md` on the md control. */
export type TreeViewSize = NonNullable<TreeViewVariants["size"]>;
/** The TreeView row sizes, smallest first. */
export const TREE_VIEW_SIZES = TREE_VIEW_SPEC_SIZE_OPTIONS satisfies readonly TreeViewSize[];
