import { tv, typeRoleMerge } from "@reddb-io/design-system/base/recipes";

export const settingsSection = tv({
  slots: {
    root: "min-w-0 rounded-lg border border-muted",
    heading: "m-0 text-heading",
    trigger: "w-full justify-start gap-[var(--reddb-spatial-gap-md)] px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-sm)] text-foreground",
    count: "numeric text-caption text-ink-muted",
    arrow: "ms-auto",
    actions: "flex flex-wrap items-center gap-[var(--reddb-spatial-gap-md)] px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-gap-md)]",
  },
  variants: { open: { true: { arrow: "rotate-180" } } },
}, typeRoleMerge);

export const settingsOverview = tv({
  slots: {
    root: "@container/overview flex min-h-0 min-w-0 flex-1 flex-col",
    toolbar: "flex shrink-0 flex-wrap items-center gap-[var(--reddb-spatial-gap-md)] border-b border-muted p-[var(--reddb-spatial-inset-md)] ps-[max(var(--reddb-spatial-inset-md),var(--reddb-spatial-icon-size-lg))]",
    toggle: "ms-auto",
    scroll: "min-h-0 flex-1",
    body: "grid min-w-0 max-w-[var(--reddb-container-wide)] gap-[var(--reddb-spatial-layout-gap-sm)] p-[var(--reddb-spatial-inset-md)]",
  },
}, typeRoleMerge);

export const inspectorPanel = tv({
  slots: {
    root: "h-full min-h-0 min-w-0",
    section: "min-w-0 bg-background",
    header: "sticky top-0 z-[var(--reddb-layer-sticky)] flex flex-wrap items-start justify-between bg-background gap-[var(--reddb-spatial-gap-md)] border-b border-muted p-[var(--reddb-spatial-inset-md)]",
    identity: "min-w-0 flex-1",
    actions: "flex items-center gap-[var(--reddb-spatial-gap-sm)]",
  },
}, typeRoleMerge);
