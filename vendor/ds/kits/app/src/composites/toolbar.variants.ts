import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { rowOverflow, typeRoleMerge } from "@reddb-io/design-system/base/recipes";

import { toolbarSpec } from "./toolbar.spec-recipe";

const collapsing = rowOverflow({ policy: "collapse" });

/**
 * The Toolbar from its Spec (the outline box or plain, orientation, and each size's item
 * height, inset and type), plus what only the web draws: open and pressed item states,
 * glyph-only squares, the divider and the collapsing overflow into More.
 */
export const toolbar = tv({
  extend: toolbarSpec,
  slots: {
    root: [
      "inline-flex items-center gap-[var(--reddb-spatial-gap-sm)]",
    ].join(" "),
    item: "inline-flex shrink-0 items-center aria-expanded:bg-state-open aria-pressed:bg-state-selected",
    // A glyph alone is a square at the toolbar's control height.
    icon: "aspect-square justify-center px-0",
    divider: "h-[var(--reddb-spatial-icon-size-md)] self-center",
    more: "inline-flex shrink-0 items-center",
  },
  variants: {
    appearance: {
      // The page ground, which GPUI's `canvas` (the Spec's `base`) draws.
      outline: { root: "rounded-md border border-muted bg-background p-[var(--reddb-spatial-inset-sm)]" },
      plain: { root: "border-0 bg-transparent p-0" },
    },
    orientation: {
      horizontal: { root: "data-[command-toolbar]:items-center" },
      vertical: { root: "flex-col items-stretch" },
    },
    size: {
      sm: { item: "h-[var(--reddb-spatial-control-height-sm)] px-[var(--reddb-spatial-inset-sm)] text-caption font-medium leading-tight" },
      md: { item: "h-[var(--reddb-spatial-control-height-md)] px-[var(--reddb-spatial-inset-md)] text-label leading-tight" },
      lg: { item: "h-[var(--reddb-spatial-control-height-lg)] px-[var(--reddb-spatial-inset-lg)] text-label leading-tight" },
    },
    overflow: { wrap: "", collapse: "" },
  },
  compoundVariants: [
    // A horizontal toolbar wraps its items onto another line by default, or
    // collapses the ones that do not fit into More. A vertical one
    // stacks and never collapses.
    { orientation: "horizontal", overflow: "wrap", class: { root: "flex-wrap" } },
    { orientation: "horizontal", overflow: "collapse", class: { root: collapsing.root(), item: collapsing.item() } },
  ],
  defaultVariants: { appearance: "outline", orientation: "horizontal", size: "md", overflow: "wrap" },
}, typeRoleMerge);

export type ToolbarVariants = VariantProps<typeof toolbar>;
export type ToolbarAppearance = NonNullable<ToolbarVariants["appearance"]>;
export type ToolbarSize = NonNullable<ToolbarVariants["size"]>;
export type ToolbarOverflow = NonNullable<ToolbarVariants["overflow"]>;
