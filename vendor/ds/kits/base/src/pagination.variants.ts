import { paginationSpec } from "./pagination.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

// The Spec holds the row and the page control; the web keeps the list reset,
// the page's minimum width and its current-page state.
export const pagination = tv({
  extend: paginationSpec,
  slots: {
    list: "m-0 list-none flex-wrap ps-0",
    page: [
      "min-w-[var(--reddb-spatial-control-height-sm)]",
      // The current page wears the shared selection language: a neutral
      // surface, full-weight ink, and a 2px ink underline — not a red
      // outline (DESIGN.md, "Interactive states").
      "aria-[current=page]:border-b-2 aria-[current=page]:border-b-foreground aria-[current=page]:bg-state-selected",
      "aria-[current=page]:font-medium aria-[current=page]:text-foreground",
    ].join(" "),
  },
  variants: {
    // With Previous/Next or a status, the controls and the list share one row
    // that wraps; the list may shrink so its pages wrap, not overflow.
    stepped: {
      true: {
        root: "flex flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)]",
        list: "min-w-0",
      },
    },
  },
}, typeRoleMerge);

export type PaginationVariants = VariantProps<typeof pagination>;
