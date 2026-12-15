import type { TableColumnAlign, TableDividers } from "./table";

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
  sort: "border-0 text-inherit font-sans text-caption font-medium [font-variant-numeric:inherit] -mx-[var(--reddb-spatial-gap-sm)] inline-flex min-h-[var(--reddb-spatial-control-height-sm)] min-w-[var(--reddb-spatial-target-min)] items-center gap-[var(--reddb-spatial-gap-sm)] rounded-sm px-[var(--reddb-spatial-gap-sm)] uppercase tracking-wide [[data-align=center]>&]:justify-center [[data-align=end]>&]:justify-end",
  root: "flex min-h-0 min-w-0 flex-col gap-[var(--reddb-spatial-layout-gap-sm)] text-foreground",
  toolButton: "inline-flex min-h-[var(--reddb-spatial-control-height-md)] items-center gap-[var(--reddb-spatial-gap-sm)] rounded-md border border-control-edge px-[var(--reddb-spatial-inset-md)] text-label",
  columnsTrigger: "inline-flex min-h-[var(--reddb-spatial-control-height-md)] cursor-pointer list-none items-center rounded-md border border-control-edge px-[var(--reddb-spatial-inset-md)] text-label text-foreground hover:border-foreground focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
  tools: "relative z-[var(--reddb-layer-dropdown)] flex shrink-0 flex-wrap items-center gap-[var(--reddb-spatial-layout-gap-sm)] rounded-lg border border-elevation-base-border bg-elevation-sunken-surface/70 px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-gap-sm)]",
  bulkBar: "flex shrink-0 flex-wrap items-center justify-between gap-[var(--reddb-spatial-gap-md)] rounded-lg border border-primary/40 bg-elevation-raised-surface px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-gap-sm)] text-caption text-foreground",
  bulkBarFloating: "fixed bottom-5 left-1/2 z-[var(--reddb-layer-toast)] flex max-w-[calc(100vw-2rem)] -translate-x-1/2 flex-wrap items-center gap-[var(--reddb-spatial-gap-md)] rounded-lg border border-primary/45 bg-elevation-overlay-surface px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-sm)] text-caption text-elevation-overlay-foreground shadow-elevation-overlay backdrop-blur-md",
  popover: "absolute z-[var(--reddb-layer-dropdown)] mt-1 min-w-52 rounded-lg border border-elevation-overlay-border bg-elevation-overlay-surface p-[var(--reddb-spatial-gap-sm)] text-elevation-overlay-foreground shadow-elevation-overlay",
  facetChip: "inline-flex items-center gap-[var(--reddb-spatial-gap-sm)] rounded-md border border-muted bg-elevation-raised-surface px-2 py-0.5 text-caption text-foreground",
  groupRow: "border-b border-muted/60 bg-elevation-sunken-surface/65",
  pinnedStart: `${pinnedCell} start-0`,
  pinnedEnd: `${pinnedCell} end-0`,
  // Native table columns must not enlarge an ancestor's intrinsic inline size.
  // Keep their width inside this scroll region, as the Base Table does.
  scroll: "min-h-0 min-w-0 max-w-full flex-1 overflow-auto rounded-lg border border-elevation-base-border bg-background [contain:inline-size] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
  summaryScroll: "min-h-0 min-w-0 max-w-full flex-1 overflow-auto border-b border-elevation-base-border [contain:inline-size] focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-focus",
  summaryHead: "border-b border-elevation-base-border text-caption font-medium text-ink-muted last:w-[10em] @xl/summary:last:w-[9em] @xl/summary:data-[align=end]:w-[6em] @xl/summary:first:w-1/4",
  scrollBorderless: "min-h-0 min-w-0 max-w-full flex-1 overflow-auto rounded-lg bg-transparent [contain:inline-size] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
  header: "sticky top-0 z-[var(--reddb-layer-raised)] bg-elevation-sunken-surface text-ink-muted",
  headerBorderless: "sticky top-0 z-[var(--reddb-layer-raised)] bg-elevation-base-surface text-ink-muted",
  head: "border-b border-elevation-base-border text-caption font-medium uppercase tracking-wide text-ink-muted",
  headGrid: "border-b border-elevation-base-border border-e border-e-muted/60 last:border-e-0 text-caption font-medium uppercase tracking-wide text-ink-muted",
  headBorderless: "border-b border-muted/40 text-caption font-medium uppercase tracking-wide text-ink-muted",
  row: "group/row border-b border-muted/60 last:border-b-0 transition-none",
  rowBorderless: "group/row border-0 transition-none",
  cell: "",
  cellBorderless: "first:rounded-s-md last:rounded-e-md",
  cellGrid: "border-e border-muted/60 last:border-e-0",
  expandedRow: "border-b border-muted/60 bg-elevation-sunken-surface/55",
  expandedRowBorderless: "bg-elevation-sunken-surface/45",
  expandedPanel: "min-w-0 max-w-full border-s-2 border-s-primary px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-sm)]",
  // The pager is Base Pagination; its row wraps (ADR 0053) and sits at the end.
  pager: "justify-end text-body",
};

export function dataTableScrollClass(dividers: TableDividers = "horizontal", virtualize = false): string {
  const base = dividers === "none" ? dataTableClasses.scrollBorderless : dataTableClasses.scroll;
  return `${base} ${virtualize ? "relative" : ""}`.trim();
}

export function dataTableHeaderClass(dividers: TableDividers = "horizontal"): string {
  return dividers === "none" ? dataTableClasses.headerBorderless : dataTableClasses.header;
}

/** Apply the same numeric contract to each column's header and body. */
export function dataTableAlignment(align?: TableColumnAlign): string {
  return align === "end" ? "text-end numeric" : "text-start";
}

export function dataTableHeadClass(dividers: TableDividers = "horizontal"): string {
  if (dividers === "none") return dataTableClasses.headBorderless;
  if (dividers === "grid") return dataTableClasses.headGrid;
  return dataTableClasses.head;
}

export function dataTableCellClass(dividers: TableDividers = "horizontal"): string {
  if (dividers === "none") return dataTableClasses.cellBorderless;
  if (dividers === "grid") return dataTableClasses.cellGrid;
  return dataTableClasses.cell;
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
  const classes = [dividers === "none" ? dataTableClasses.rowBorderless : dataTableClasses.row];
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
