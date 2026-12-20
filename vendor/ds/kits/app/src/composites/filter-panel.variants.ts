import { tv, typeRoleMerge } from "@reddb-io/design-system/base/recipes";

export const filterPanel = tv({
  slots: {
    // Scope the caption to filter content only. Portalled calendars and adjacent links keep their roles.
    controls: "grid min-w-0 gap-[var(--reddb-spatial-gap-md)]",
    scope: [
      "text-caption",
      "[--reddb-type-label-font-size:var(--reddb-type-caption-font-size)]",
      "[--reddb-type-label-glyph-size:var(--reddb-type-caption-glyph-size)]",
      "[--reddb-type-label-glyph-gap:var(--reddb-type-caption-glyph-gap)]",
      "pointer-fine:[--reddb-editable-text-sm:var(--reddb-type-caption-font-size)]",
      "pointer-fine:[--reddb-editable-text-md:var(--reddb-type-caption-font-size)]",
    ].join(" "),
    // The search reads as a line of the menu: a glyph and text until it takes focus.
    searchRow: "flex min-w-0 items-center gap-[var(--reddb-spatial-gap-sm)]",
    searchField: "relative min-w-0 flex-1",
    searchIcon: "pointer-events-none absolute inset-y-0 start-0 inline-flex w-[var(--reddb-spatial-control-height-md)] items-center justify-center text-ink-muted",
    searchInput: "border-transparent bg-transparent ps-[var(--reddb-spatial-control-height-md)] hover:bg-state-hover",
    tags: "flex max-h-[25dvh] overflow-y-auto p-[var(--reddb-spatial-gap-sm)] min-w-0 flex-wrap gap-[var(--reddb-spatial-gap-sm)]",
    tag: "min-w-0 max-w-full",
    tagLabel: "truncate",
    navigation: "max-h-[34dvh] overflow-y-auto",
    toggle: "me-[var(--reddb-spatial-gap-md)] aria-pressed:bg-state-open",
    body: "min-w-0",
    header: "sticky top-0 z-[var(--reddb-layer-sticky)] grid gap-[var(--reddb-spatial-gap-md)] bg-elevation-sunken-surface",
    label: "flex items-center justify-between px-[var(--reddb-spatial-gap-sm)] text-caption font-medium",
    count: "numeric shrink-0 text-caption text-ink-muted",
  },
  variants: { contained: { true: {
    // The filters continue the menu: one rule under the links, no box of their own.
    body: "border-t border-muted",
    header: "py-[var(--reddb-spatial-inset-sm)]",
  } } },
}, typeRoleMerge);
