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
    tags: "flex max-h-[25dvh] overflow-y-auto p-[var(--reddb-spatial-gap-sm)] min-w-0 flex-wrap gap-[var(--reddb-spatial-gap-sm)]",
    tag: "min-w-0 max-w-full",
    tagLabel: "truncate",
    summary: "flex flex-wrap items-center justify-between gap-[var(--reddb-spatial-gap-sm)]",
    navigation: "max-h-[34dvh] overflow-y-auto",
    toggle: "me-[var(--reddb-spatial-gap-md)] aria-pressed:bg-state-open",
    body: "min-w-0",
    header: "sticky top-0 z-[var(--reddb-layer-sticky)] grid gap-[var(--reddb-spatial-gap-md)] bg-elevation-sunken-surface",
    label: "flex items-center justify-between text-caption font-medium",
    count: "numeric text-caption text-ink-muted",
  },
  variants: { contained: { true: {
    body: "h-full overflow-y-auto overscroll-contain rounded-md border border-muted border-s-2 border-s-control-edge bg-background px-[var(--reddb-spatial-inset-sm)]",
    header: "bg-background py-[var(--reddb-spatial-inset-sm)]",
  } } },
}, typeRoleMerge);
