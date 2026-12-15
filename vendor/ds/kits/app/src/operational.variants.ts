import { tv } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
export const operational = tv({
  slots: {
    root: "min-w-0 wrap-break-word rounded-[var(--reddb-radius-lg)] border border-muted bg-elevation-raised-surface p-[var(--reddb-spatial-inset-md)] text-foreground",
    properties:
      "wrap-break-word [--reddb-composition-dl-cols:minmax(0,1fr)_minmax(0,1fr)] [--reddb-composition-dl-detail-align:end]",
    controls: "flex flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)]",
    speed: "w-[calc(var(--reddb-spatial-control-height-md)*3)] min-w-0",
    seek: "grid-cols-[auto_minmax(0,1fr)_auto] items-center gap-x-[var(--reddb-spatial-gap-md)]",
    body: "grid min-w-0 gap-[var(--reddb-spatial-gap-md)]",
    header:
      "flex min-w-0 flex-wrap items-center justify-between gap-[var(--reddb-spatial-gap-sm)]",
    title: "m-0 min-w-0 wrap-break-word text-body font-medium",
    description: "m-0 wrap-break-word text-caption text-ink-muted",
    reading: "text-body numeric",
    row: "flex min-w-0 flex-wrap items-baseline justify-between gap-[var(--reddb-spatial-gap-md)]",
    list: "m-0 grid list-none gap-[var(--reddb-spatial-gap-md)] p-0",
    actions: "flex flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)]",
  },
}, typeRoleMerge);
