import { tv } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";

/** One Density-responsive composition for field associations and independently named actions. */
export const settingsRow = tv({
  slots: {
    root: "@container/settings-row w-full min-w-0 border-b border-muted py-[var(--reddb-spatial-inset-md)] last:border-b-0",
    row: "grid min-w-0 gap-[var(--reddb-spatial-layout-gap-sm)] @sm/settings-row:grid-cols-[minmax(0,1fr)_minmax(0,1fr)] @sm/settings-row:items-center",
    copy: "grid min-w-0 content-start gap-[var(--reddb-spatial-gap-sm)]",
    label: "m-0 wrap-break-word text-body font-medium text-foreground",
    description: "m-0 wrap-break-word text-caption text-ink-muted",
    control: "min-w-0",
    end: "grid min-w-0 content-start gap-[var(--reddb-spatial-gap-sm)]",
    actions: "flex min-w-0 flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)] @sm/settings-row:justify-end",
    hint: "font-code text-caption text-ink-muted",
    heading: "flex min-w-0 flex-wrap items-baseline gap-[var(--reddb-spatial-gap-md)]",
    wideActions: "flex min-w-0 flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)] pt-[var(--reddb-spatial-layout-gap-sm)]",
    required: "ms-[var(--reddb-spatial-gap-sm)]",
    error: "m-0 wrap-break-word text-caption text-feedback-danger-foreground",
  },
}, typeRoleMerge);
