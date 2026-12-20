// Table's token-only appearance seam; native table elements own semantics.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const table = tv({
  slots: {
    root: [
      // A wide native table must not enlarge an ancestor grid/flex item's
      // automatic minimum width. Isolate its inline intrinsic size while
      // retaining native block sizing, sticky headers and scroll behavior.
      "min-w-0 max-w-full overflow-x-auto rounded-md [contain:inline-size]",
      "focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
    ].join(" "),
    table: "w-full text-left text-body text-foreground",
    caption: [
      "caption-top px-[var(--reddb-spatial-inset-md)]",
      "pb-[var(--reddb-spatial-inset-sm)] text-left font-medium text-foreground",
    ].join(" "),
    // No shadow at rest; once a row has passed under it, the scroll shadow
    // (the Tokens Layer's `.reddb-scroll-shadow`, over one row of the root's
    // --reddb-scroll-shadow-range).
    header: "reddb-scroll-shadow sticky top-0 z-[var(--reddb-layer-raised)] border-b border-elevation-sunken-border bg-elevation-sunken-surface/80 backdrop-blur-sm",
    row: "transition-none",
    bodyRow: "transition-none hover:bg-state-hover",
    head: [
      "px-[var(--reddb-spatial-inset-md)]",
      "align-middle text-caption font-medium uppercase tracking-wide text-ink-muted",
    ].join(" "),
    cell: [
      "px-[var(--reddb-spatial-inset-md)]",
      "align-middle text-foreground",
    ].join(" "),
  },
  variants: {
    dividers: {
      none: {
        header: "border-b border-muted bg-transparent shadow-none",
        row: "border-0",
        bodyRow: "border-0",
        cell: "first:rounded-s-md last:rounded-e-md",
        table: "border-separate border-spacing-y-0.5",
      },
      // A collapsed border belongs to the table's grid, so it scrolls away from a
      // stuck header. The header keeps its rule as a line drawn inside its own
      // headings; the border stays, transparent, so nothing moves.
      horizontal: {
        header: "border-b-transparent",
        row: "border-b border-muted last:border-b-0",
        bodyRow: "border-b border-muted last:border-b-0",
        head: "relative after:pointer-events-none after:absolute after:inset-x-0 after:bottom-0 after:h-px after:bg-elevation-sunken-border",
        table: "border-collapse",
      },
      grid: {
        header: "border-b-transparent",
        row: "border-b border-muted last:border-b-0",
        bodyRow: "border-b border-muted last:border-b-0",
        head: "border-e border-muted last:border-e-0 relative after:pointer-events-none after:absolute after:inset-x-0 after:bottom-0 after:h-px after:bg-elevation-sunken-border",
        cell: "border-e border-muted last:border-e-0",
        table: "border-collapse",
      },
    },
    striped: {
      true: { bodyRow: "even:bg-state-subtle" },
    },
    // Row height on the row-height roles. `md` is the table row (row-md, with
    // the table inset); `sm` is row-sm, for a dense table beside a list or
    // inspector. A cell's `height` is its floor, so wrapped text still grows it.
    size: {
      sm: {
        root: "[--reddb-scroll-shadow-range:var(--reddb-spatial-row-sm)]",
        head: "h-[var(--reddb-spatial-row-sm)] py-0",
        cell: "h-[var(--reddb-spatial-row-sm)] py-0",
      },
      md: {
        root: "[--reddb-scroll-shadow-range:var(--reddb-spatial-table-row)]",
        head: "table-cell-rhythm",
        cell: "table-cell-rhythm",
      },
    },
  },
  defaultVariants: { dividers: "horizontal", striped: false, size: "md" },
}, typeRoleMerge);

export type TableVariants = VariantProps<typeof table>;
export type TableDividers = NonNullable<TableVariants["dividers"]>;
/** A Table row height: `sm` (row-sm) or `md` (row-md, the table row; the default). */
export type TableSize = NonNullable<TableVariants["size"]>;
/** The Table row sizes, smallest first. */
export const TABLE_SIZES = ["sm", "md"] as const satisfies readonly TableSize[];
