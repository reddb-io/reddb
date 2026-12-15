import { tv, typeRoleMerge } from "@reddb-io/design-system/base/recipes";
export const monitorStyles = tv({
  slots: {
    root: "m-0 grid grid-cols-[minmax(0,1fr)] min-w-0 gap-[var(--reddb-spatial-gap-md)] text-foreground [--color-primary:var(--reddb-color-series-1)]",
    header: "flex h-[var(--reddb-spatial-control-height-md)] min-w-0 flex-nowrap items-center gap-[var(--reddb-spatial-gap-md)] whitespace-nowrap text-label",
    title: "inline-flex min-w-0 max-w-[60%] shrink-0 items-center gap-[var(--reddb-spatial-gap-sm)]",
    titleText: "truncate",
    legend: "ms-auto flex h-full min-w-0 items-center gap-[var(--reddb-spatial-gap-md)] whitespace-nowrap text-caption numeric",
    reading: "inline-flex shrink-0 items-center gap-[var(--reddb-spatial-gap-sm)] whitespace-nowrap text-caption numeric",
    name: "shrink-0",
    more: "pointer-events-none absolute end-0 hidden text-ink-muted data-[clipped]:block",
    footer: "flex items-center gap-[var(--reddb-spatial-gap-md)] text-caption numeric text-ink-muted",
    plot: "relative min-w-0 focus-within:outline-2 focus-within:outline-focus",
    axis: "pointer-events-none absolute inset-0 text-ink-muted numeric text-caption",
    control: "absolute inset-0 m-0 h-full w-full opacity-0 cursor-crosshair",
    cursor: "pointer-events-none absolute inset-y-0 border-s border-dashed border-foreground",
    line: "absolute w-full border-t border-muted",
    label: "absolute end-full pe-[var(--reddb-spatial-gap-md)] -translate-y-1/2",
    times: "flex justify-between text-ink-muted text-caption numeric",
    matrix: "absolute bottom-0 overflow-visible fill-ink-muted",
    lane: "absolute start-0 text-ink-muted text-caption",
  },
  variants: {
    overflow: {
      scroll: { legend: "overflow-x-auto overflow-y-hidden overscroll-x-contain [scrollbar-width:thin] focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-focus" },
      truncate: { legend: "relative overflow-hidden" },
    },
    axes: { true: {
    plot: "ms-[max(4ch,var(--reddb-spatial-inset-md))] me-[var(--reddb-spatial-inset-sm)]",
    lane: "-start-[max(4ch,var(--reddb-spatial-inset-md))]",
    times: "ms-[max(4ch,var(--reddb-spatial-inset-md))] me-[var(--reddb-spatial-inset-sm)]",
  } } },
}, typeRoleMerge);
