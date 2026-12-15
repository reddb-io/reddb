import { tv, typeRoleMerge } from "@reddb-io/design-system/base/recipes";

const target = "min-h-[max(var(--reddb-spatial-control-height-sm),var(--reddb-spatial-target-min))] min-w-[var(--reddb-spatial-target-min)]";

/** Apply sizing to the toolbar's own controls. Slotted actions keep their own recipes. */
export const dashboardToolbar = tv({
  slots: {
    // Bundled consumers may not load a global box-sizing reset.
    root: "box-border flex w-full min-w-0 flex-wrap items-center justify-between gap-[var(--reddb-spatial-gap-sm)] rounded-md border border-muted bg-elevation-raised-surface px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-gap-sm)] text-caption text-foreground",
    live: target,
    identity: "flex min-w-0 max-w-full items-center gap-[var(--reddb-spatial-gap-md)]",
    facets: "flex min-w-0 max-w-full flex-wrap items-center gap-[var(--reddb-spatial-gap-md)]",
    actions: "flex min-w-0 max-w-full flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)]",
    group: "box-border inline-flex max-w-full flex-wrap items-center rounded-md border border-muted bg-elevation-sunken-surface p-[var(--reddb-spatial-gap-sm)] font-code",
    action: [target, "inline-flex items-center justify-center rounded-sm border-0 px-[var(--reddb-spatial-inset-sm)] text-caption leading-tight font-code numeric"],
  },
}, typeRoleMerge);
