import type { TableColumnAlign, TableDividers } from "./table";
import { dataTable, type DataTableSize } from "./data-table.variants";

// Keep an opaque layer above scrolling text, then tint it like the rest of
// the row. A translucent selection background alone would expose cells below.
const pinnedCell = [
  "sticky z-[var(--reddb-layer-raised)] bg-elevation-base-surface [&:is(th)]:bg-elevation-sunken-surface",
  "before:pointer-events-none before:absolute before:inset-0 before:-z-10",
  "group-hover/row:before:bg-state-hover group-aria-selected/row:before:bg-state-selected",
].join(" ");

/** Shared grid geometry and materials for both framework implementations. */
export const dataTableClasses = {
  // Native buttons can reset the header's font and ink and add an outset border.
  sort: "border-0 text-inherit font-sans text-caption font-medium [font-variant-numeric:inherit] -mx-[var(--reddb-spatial-gap-sm)] inline-flex min-h-[var(--reddb-spatial-control-height-sm)] min-w-[var(--reddb-spatial-target-min)] max-w-full items-center gap-[var(--reddb-spatial-gap-sm)] rounded-sm px-[var(--reddb-spatial-gap-sm)] uppercase tracking-wide [[data-align=center]>&]:justify-center [[data-align=end]>&]:justify-end",
  root: "flex min-h-0 min-w-0 flex-col gap-[var(--reddb-spatial-layout-gap-sm)] text-foreground",
  toolButton: "inline-flex min-h-[var(--reddb-spatial-control-height-md)] items-center gap-[var(--reddb-spatial-gap-sm)] rounded-md border border-control-edge px-[var(--reddb-spatial-inset-md)] text-label",
  columnsTrigger: "inline-flex min-h-[var(--reddb-spatial-control-height-md)] cursor-pointer list-none items-center rounded-md border border-control-edge px-[var(--reddb-spatial-inset-md)] text-label text-foreground hover:border-foreground focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
  tools: "relative z-[var(--reddb-layer-dropdown)] flex shrink-0 flex-wrap items-center gap-[var(--reddb-spatial-layout-gap-sm)] rounded-lg border border-elevation-base-border bg-elevation-sunken-surface/70 px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-gap-sm)]",
  bulkBar: "flex shrink-0 flex-wrap items-center justify-between gap-[var(--reddb-spatial-gap-md)] rounded-lg border border-primary/40 bg-elevation-raised-surface px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-gap-sm)] text-caption text-foreground",
  bulkBarFloating: "fixed bottom-5 left-1/2 z-[var(--reddb-layer-toast)] flex max-w-[calc(100vw-2rem)] -translate-x-1/2 flex-wrap items-center gap-[var(--reddb-spatial-gap-md)] rounded-lg border border-primary/45 bg-elevation-overlay-surface px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-sm)] text-caption text-elevation-overlay-foreground shadow-elevation-overlay backdrop-blur-md",
  popover: "absolute z-[var(--reddb-layer-dropdown)] mt-1 min-w-52 rounded-lg border border-elevation-overlay-border bg-elevation-overlay-surface p-[var(--reddb-spatial-gap-sm)] text-elevation-overlay-foreground shadow-elevation-overlay",
  facetChip: "inline-flex items-center gap-[var(--reddb-spatial-gap-sm)] rounded-md border border-muted bg-elevation-raised-surface px-2 py-0.5 text-caption text-foreground",
  groupRow: "border-b border-muted bg-elevation-sunken-surface/65",
  pinnedStart: `${pinnedCell} start-0`,
  pinnedEnd: `${pinnedCell} end-0`,
  // Merged over the Spec's head: a summary's headings keep their case, on fixed column shares.
  summaryHead: "normal-case tracking-normal last:w-[10em] @xl/summary:last:w-[9em] @xl/summary:data-[align=end]:w-[6em] @xl/summary:first:w-1/4",
  expandedRow: "border-b border-muted bg-elevation-sunken-surface/55",
  expandedRowBorderless: "bg-elevation-sunken-surface/45",
  expandedPanel: "min-w-0 max-w-full border-s-2 border-s-primary px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-sm)]",
  // The pager is Base Pagination; its row wraps and sits at the end.
  pager: "justify-end text-body",
};

// Native table columns must not enlarge an ancestor's intrinsic inline size.
// Keep their width inside this scroll region, as the Base Table does.
// A summary sits on its section's surface, closed by the Spec's edge rule alone.
export function dataTableScrollClass(dividers: TableDividers = "horizontal", virtualize = false, summary = false): string {
  const base = summary
    ? dataTable({ summary: true }).frame({ class: "bg-transparent focus-visible:-outline-offset-2" })
    : dataTable().frame({ class: dividers === "none" && "border-0 bg-transparent" });
  return `${base} ${virtualize ? "relative" : ""}`.trim();
}

/** The caption above the headings, inside the frame; hidden, it names the table for assistive technology. */
export function dataTableCaptionClass(hidden = false): string {
  return hidden ? "sr-only" : dataTable().caption({ class: "caption-top text-left" });
}

// The scroll shadow under the sticky header comes in over one row of the
// table's size, the row height its cells take.
const SCROLL_SHADOW_RANGE: Record<DataTableSize, string> = {
  xs: "[--reddb-scroll-shadow-range:var(--reddb-spatial-row-xs)]",
  sm: "[--reddb-scroll-shadow-range:var(--reddb-spatial-row-sm)]",
  md: "[--reddb-scroll-shadow-range:var(--reddb-spatial-table-row)]",
  lg: "[--reddb-scroll-shadow-range:var(--reddb-spatial-control-height-2xl)]",
};

export function dataTableHeaderClass(dividers: TableDividers = "horizontal", summary = false, size: DataTableSize = "md"): string {
  if (summary) return dataTable({ summary: true }).header();
  return dataTable().header({
    class: [
      "reddb-scroll-shadow sticky top-0 z-[var(--reddb-layer-raised)]",
      SCROLL_SHADOW_RANGE[size],
      dividers === "none" && "bg-elevation-base-surface",
    ],
  });
}

/**
 * Apply the same numeric contract to each column's header and body. A numeric
 * column keeps its figures on one line, so the table never narrows it below them.
 */
export function dataTableAlignment(align?: TableColumnAlign): string {
  return align === "end" ? "text-end numeric whitespace-nowrap" : "text-start";
}

/**
 * A text value's line. Its column reads it at its full width while the row has room
 * and gives way down to its inset when it has not, as `minmax(0, max-content)` sizes
 * it; the Spec's `text` slot inside ends the value in an ellipsis.
 */
export const dataTableLine = "grid grid-cols-[minmax(0,max-content)]";

/** The Spec's `text` slot: one line, ending in an ellipsis. */
export function dataTableText(extra = ""): string {
  return dataTable().text({ class: extra });
}

/**
 * A column heading: the Spec's head at this size, in capitals as an eyebrow reads.
 * `extra` merges over it, so a gutter column's own inset replaces the cell inset.
 */
export function dataTableHeadClass(dividers: TableDividers = "horizontal", size: DataTableSize = "md", extra = ""): string {
  return dataTable({ size }).head({
    class: [
      "uppercase",
      dividers === "none" && "border-muted",
      // A collapsed border belongs to the table's grid and scrolls away from the
      // stuck header: the rule is drawn inside the heading, over the same
      // border, now transparent, so nothing moves. Separate borders (`none`)
      // are the cell's own and stay with it.
      dividers !== "none" && "border-b-transparent relative after:pointer-events-none after:absolute after:inset-x-0 after:bottom-0 after:h-px after:bg-elevation-base-border",
      dividers === "grid" && "border-e border-e-muted last:border-e-0",
      extra,
    ],
  });
}

/** A body cell: the Spec's cell at this size; `extra` merges over it, as for a heading. */
export function dataTableCellClass(dividers: TableDividers = "horizontal", size: DataTableSize = "md", extra = ""): string {
  return dataTable({ size }).cell({
    class: [
      dividers === "none" && "first:rounded-s-md last:rounded-e-md",
      dividers === "grid" && "border-e border-muted last:border-e-0",
      extra,
    ],
  });
}

/** Selection takes precedence over hover, which takes precedence over a subtle stripe. */
export function dataTableRowClass(
  index: number,
  striped: boolean,
  selectable: boolean,
  selected: boolean,
  dividers: TableDividers = "horizontal",
  expanded = false,
  inspected = false,
): string {
  const classes = [dividers === "none" ? dataTable().row({ class: "border-0" }) : dataTable().row()];
  if (selectable) classes.push("cursor-pointer");
  if (selected) classes.push("bg-state-selected", "font-medium");
  else if (inspected) classes.push("bg-state-hover");
  else if (expanded) classes.push("bg-elevation-sunken-surface/40");
  else {
    if (striped && index % 2 === 1) classes.push("bg-state-subtle");
    classes.push("hover:bg-state-hover");
  }
  return classes.join(" ");
}

/** Explorer chrome has its own bands; it never recolors the grid's content. */
export const tableExplorerClasses = {
  root: "flex h-full w-full min-h-0 min-w-0 flex-col bg-background text-foreground",
  toolbar: "flex shrink-0 flex-wrap items-center gap-[var(--reddb-spatial-gap-md)] border-b border-elevation-base-border bg-elevation-sunken-surface px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-sm)] text-caption",
  filters: "grid max-h-[25%] shrink-0 overflow-auto grid-cols-[repeat(auto-fit,minmax(min(100%,12rem),1fr))] gap-[var(--reddb-spatial-gap-md)] border-b border-elevation-base-border bg-elevation-sunken-surface p-[var(--reddb-spatial-inset-md)]",
  filter: "grid min-w-0 gap-[var(--reddb-spatial-gap-sm)] text-caption text-ink-muted",
  grid: "min-h-0 flex-1 overflow-hidden p-[var(--reddb-spatial-inset-sm)]",
  footer: "m-0 shrink-0 border-t border-elevation-base-border bg-elevation-sunken-surface px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-sm)] text-caption text-ink-muted",
};
