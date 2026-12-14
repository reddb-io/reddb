/** Shared token-backed presentation for both developer panel adapters. */
export const developerPanelClasses = {
  root: "@container inset-x-0 bottom-0 z-[var(--reddb-layer-dock)] flex flex-col border-t border-control-edge bg-elevation-base-surface text-foreground shadow-xl",
  expanded: "h-[min(50vh,35rem)] overflow-hidden",
  maximized: "top-0 h-auto overflow-hidden",
  resize: "absolute inset-x-0 top-0 z-[var(--reddb-layer-raised)] h-1 cursor-row-resize touch-none select-none bg-muted hover:bg-control-edge focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus before:absolute before:inset-x-0 before:-inset-y-2.5 before:content-[\'\']",
  collapsedToolbar: "flex items-center bg-elevation-raised-surface",
  toolbar: "flex min-h-[var(--reddb-spatial-control-height-md)] flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)] border-b border-muted bg-elevation-raised-surface px-[var(--reddb-spatial-inset-md)]",
  contexts: "min-h-0 min-w-0 flex-1 [&>div]:flex [&>div]:h-full [&>div]:min-h-0 [&>div]:flex-col [&_[data-tabs-header]]:bg-elevation-raised-surface @lg:[&>div>[data-tabs-header]]:flex-nowrap [&>div>[data-tabs-header]]:items-end [&>div>[data-tabs-header]]:gap-0 [&>div>[data-tabs-header]]:ps-[var(--reddb-spatial-inset-sm)] [&>div>[data-tabs-header]]:pe-0",
  contextBody: "flex min-h-0 flex-1 flex-col overflow-hidden p-0 [&[hidden]]:hidden",
  contextToolbar: "shrink-0 border-b border-muted bg-elevation-raised-surface px-[var(--reddb-spatial-inset-sm)] [&_[data-toolbar-item]]:text-caption",
  title: "block min-w-[var(--reddb-spatial-target-min)] max-w-max flex-1 self-center truncate whitespace-nowrap text-start text-body font-medium text-foreground",
  headerActions: "ms-auto flex min-w-0 shrink-0 items-center self-center [&_button]:text-caption",
  customBody: "min-h-0 flex-1 overflow-auto text-caption",
  inspector: "@container/inspector h-full min-h-0 min-w-0",
  // Scroll the stacked regions together, so the filter cannot consume the history's entire track.
  content: "grid h-full min-h-0 grid-cols-1 content-start grid-rows-[max-content_max-content] overflow-auto @lg/inspector:content-stretch @lg/inspector:grid-cols-[minmax(16rem,2fr)_minmax(0,3fr)] @lg/inspector:grid-rows-1 @lg/inspector:overflow-hidden",
  list: "flex min-h-0 min-w-0 flex-col overflow-hidden border-b border-muted bg-elevation-sunken-surface @lg:border-b-0 @lg:border-r",
  listToolbar: "flex items-center gap-[var(--reddb-spatial-gap-sm)] border-b border-muted p-[var(--reddb-spatial-inset-sm)]",
  listRows: "@container/requests min-h-0 max-h-[12lh] overflow-auto @lg/inspector:max-h-none",
  detail: "flex min-h-0 min-w-0 flex-col overflow-hidden text-caption",
  detailBody: "min-h-0 flex-1 overflow-auto p-[var(--reddb-spatial-inset-sm)]",
  row: "flex w-full min-w-0 items-center gap-[var(--reddb-spatial-gap-sm)] min-h-[var(--reddb-spatial-control-height-sm)] border-b border-muted px-[var(--reddb-spatial-inset-sm)] py-0 @max-md/requests:py-[var(--reddb-spatial-gap-sm)] text-left text-caption *:flex-1",
  // A request row is one line when the list is wide enough to give the target
  // room, and two lines in a narrow list: time, source and status above, the
  // method and target alone on the line below, so a truncated target never runs
  // under the status badge.
  rowBody: "grid w-full min-w-0 grid-cols-[minmax(0,1fr)_auto] items-center gap-x-[var(--reddb-spatial-gap-sm)] gap-y-0.5 [grid-template-areas:'meta_status'_'request_request'] @md/requests:grid-cols-[auto_minmax(0,1fr)_auto] @md/requests:[grid-template-areas:'meta_request_status']",
  rowMeta: "flex min-w-0 items-center gap-[var(--reddb-spatial-gap-sm)] [grid-area:meta]",
  rowRequest: "flex min-w-0 items-center gap-[var(--reddb-spatial-gap-sm)] [grid-area:request]",
  rowStatus: "flex shrink-0 items-center justify-self-end gap-[var(--reddb-spatial-gap-md)] [grid-area:status]",
  tabs: "min-h-0 flex-1 [&>div]:flex [&>div]:h-full [&>div]:min-h-0 [&>div]:flex-col [&_[data-tabs-header]]:bg-elevation-raised-surface [&_[data-tabs-header]]:px-[var(--reddb-spatial-inset-sm)]",
  summary: "flex min-w-0 shrink-0 flex-wrap items-center min-h-[var(--reddb-spatial-control-height-sm)] gap-[var(--reddb-spatial-gap-sm)] border-b border-muted bg-elevation-raised-surface px-[var(--reddb-spatial-inset-sm)]",
  // The target keeps at least 20ch: in a narrow panel the status wraps to the
  // next line instead of sitting over the truncated target.
  summaryTarget: "min-w-0 flex-1 basis-[min(100%,20ch)] truncate font-mono",
  requestActions: "ms-auto flex shrink-0 items-center [&_button]:text-caption",
  tabActions: "border-0 bg-transparent p-0 [&_[data-toolbar-item]]:text-caption",
  text: "min-w-0 whitespace-pre-wrap wrap-break-word font-mono text-caption",
  muted: "text-ink-muted",
  cell: "wrap-anywhere px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-inset-sm)] text-left align-top",
  stack: "flex flex-col gap-[var(--reddb-spatial-gap-md)]",
};
