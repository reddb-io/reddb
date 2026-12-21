import { tv, typeRoleMerge } from "@reddb-io/design-system/base/recipes";

import { INSPECTOR_PANEL_SPEC_SIZE_OPTIONS, inspectorPanelSpec } from "./inspector-panel.spec-recipe";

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

/**
 * InspectorPanel from its Spec (the ground, the header's layout, inset, gap and rule,
 * the actions' gap and the details' inset at each size), plus what only the web draws:
 * the scrolling region around the panel, and the header that sticks over the details
 * and casts the scroll shadow once a row has passed under it. The Spec's `root` is the
 * panel's ground, the section inside the scrolling region.
 */
export const inspectorPanel = tv({
  extend: inspectorPanelSpec,
  slots: {
    // The header casts the scroll shadow once one detail row has passed under it.
    scroll: "h-full min-h-0 min-w-0 [--reddb-scroll-shadow-range:var(--reddb-spatial-row-md)]",
    // The page ground, which GPUI's `canvas` (the Spec's `base`) draws.
    root: "bg-background",
    header: "reddb-scroll-shadow sticky top-0 z-[var(--reddb-layer-sticky)] bg-background",
  },
}, typeRoleMerge);

/** InspectorPanel's sizes, from its Component Spec. */
export const INSPECTOR_PANEL_SIZES = INSPECTOR_PANEL_SPEC_SIZE_OPTIONS;
export type InspectorPanelSize = (typeof INSPECTOR_PANEL_SIZES)[number];
