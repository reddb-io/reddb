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
    header: "sticky top-0 z-[var(--reddb-layer-raised)] border-b border-elevation-sunken-border bg-elevation-sunken-surface/80 backdrop-blur-sm",
    row: "transition-none",
    bodyRow: "transition-none hover:bg-state-hover",
    head: [
      "px-[var(--reddb-spatial-inset-md)] table-cell-rhythm",
      "align-middle text-caption font-medium uppercase tracking-wide text-ink-muted",
    ].join(" "),
    cell: [
      "px-[var(--reddb-spatial-inset-md)] table-cell-rhythm",
      "align-middle text-foreground",
    ].join(" "),
  },
  variants: {
    dividers: {
      none: {
        header: "border-b border-muted/40 bg-transparent shadow-none",
        row: "border-0",
        bodyRow: "border-0",
        cell: "first:rounded-s-md last:rounded-e-md",
        table: "border-separate border-spacing-y-0.5",
      },
      horizontal: {
        row: "border-b border-muted/60 last:border-b-0",
        bodyRow: "border-b border-muted/60 last:border-b-0",
        table: "border-collapse",
      },
      grid: {
        row: "border-b border-muted/70 last:border-b-0",
        bodyRow: "border-b border-muted/70 last:border-b-0",
        head: "border-e border-muted/60 last:border-e-0",
        cell: "border-e border-muted/60 last:border-e-0",
        table: "border-collapse",
      },
    },
    striped: {
      true: { bodyRow: "even:bg-state-subtle" },
    },
  },
  defaultVariants: { dividers: "horizontal", striped: false },
}, typeRoleMerge);

export type TableVariants = VariantProps<typeof table>;
export type TableDividers = NonNullable<TableVariants["dividers"]>;
