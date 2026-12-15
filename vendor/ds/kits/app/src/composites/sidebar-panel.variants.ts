import { tv } from "@reddb-io/design-system/base/recipes";

export const sidebarPanel = tv({
  slots: {
    dock: "relative flex h-full min-h-0 w-0 max-w-full shrink-0 bg-elevation-sunken-surface text-foreground",
    content: "grid min-h-0 min-w-0 flex-1 grid-rows-[minmax(0,1fr)]",
    // The seam takes no layout width. Only the tab and resize hit area accept input.
    edge: "pointer-events-none absolute inset-y-0 end-0 z-[var(--reddb-layer-sticky)] flex w-0 flex-col items-center pt-[var(--reddb-spatial-inset-sm)]",
    toggle: "group/disclosure pointer-events-auto grid w-[var(--reddb-spatial-target-min)] min-h-[var(--reddb-spatial-target-min)] shrink-0 place-items-center rounded-sm p-0 hover:bg-transparent active:bg-transparent",
    tab: [
      "grid place-items-center rounded-sm border border-muted bg-elevation-base-surface shadow-sm",
      "w-[calc(var(--reddb-spatial-icon-size-sm)*1.5)] aspect-[9/16]",
      "group-hover/disclosure:border-control-edge group-hover/disclosure:bg-elevation-raised-surface group-active/disclosure:bg-elevation-sunken-surface",
    ].join(" "),
    grip: [
      "pointer-events-auto relative min-h-0 w-[var(--reddb-spatial-gap-lg)] flex-1 touch-none cursor-col-resize select-none pointer-coarse:w-[var(--reddb-spatial-target-min)]",
      "before:absolute before:inset-y-0 before:start-1/2 before:w-px hover:before:bg-control-edge active:before:bg-foreground focus-visible:before:bg-focus",
    ].join(" "),
    toggleIcon: "rtl:-scale-x-100",
    // Keep the original slots for consumers using a fixed left arrow.
    hideIcon: "rtl:-scale-x-100",
    showIcon: "-scale-x-100 rtl:scale-x-100",
    root: "flex min-h-0 min-w-0 flex-col bg-elevation-sunken-surface text-foreground",
    toolbar: "flex shrink-0 flex-wrap items-center justify-between gap-[var(--reddb-spatial-gap-sm)] border-b border-muted px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-gap-sm)]",
    header: "flex shrink-0 min-w-0 flex-wrap items-center justify-between gap-[var(--reddb-spatial-gap-md)] px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-sm)]",
    actions: "ms-auto flex shrink-0 items-center gap-[var(--reddb-spatial-gap-sm)]",
    controls: "grid shrink-0 gap-[var(--reddb-spatial-gap-md)] px-[var(--reddb-spatial-inset-md)] pb-[var(--reddb-spatial-inset-sm)]",
    body: "min-h-0 min-w-0 flex-1 px-[var(--reddb-spatial-inset-sm)] pb-[var(--reddb-spatial-inset-sm)]",
    footer: "shrink-0 border-t border-muted p-[var(--reddb-spatial-inset-sm)]",
  },
  variants: {
    controlsFirst: {
      true: {
        header: "sr-only",
        controls: "pt-[var(--reddb-spatial-inset-sm)] pe-[max(var(--reddb-spatial-inset-md),var(--reddb-spatial-target-min)/2)]",
      },
    },
  },
});
