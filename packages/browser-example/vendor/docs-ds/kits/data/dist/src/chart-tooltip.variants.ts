import { tv, typeRoleMerge } from "@reddb-io/design-system/base/recipes";

// The tooltip has fixed slots and never accepts caller overrides.
export const chartHoverTooltipClasses = {
  root: [
    "pointer-events-none absolute z-[var(--reddb-layer-tooltip)] max-w-64 select-none",
    "rounded-md border border-elevation-overlay-border bg-elevation-overlay-surface/85 backdrop-blur-md",
    "px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-gap-sm)]",
    "text-caption text-elevation-overlay-foreground shadow-elevation-overlay",
    "transition-[transform,opacity] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)]",
  ].join(" "),
  header: "mb-[var(--reddb-spatial-gap-sm)] flex flex-wrap items-baseline justify-between gap-x-[var(--reddb-spatial-gap-md)] gap-y-0 border-b border-muted pb-[var(--reddb-spatial-gap-sm)]",
  title: "min-w-0 max-w-full truncate font-medium text-foreground",
  subtitle: "max-w-full truncate font-code text-ink-muted numeric",
  list: "m-0 flex list-none flex-col gap-[var(--reddb-spatial-gap-sm)] p-0",
  row: "flex items-center justify-between gap-[var(--reddb-spatial-gap-md)]",
  labelGroup: "flex min-w-0 items-center gap-[var(--reddb-spatial-gap-sm)]",
  swatch: "size-[var(--reddb-spatial-gap-md)] shrink-0 rounded-full",
  label: "truncate text-ink-muted",
  valueGroup: "flex shrink-0 items-baseline gap-[var(--reddb-spatial-gap-sm)] font-code numeric",
  value: "font-medium text-foreground",
  detail: "text-ink-muted",
} as const;

/** Consumers with overrides use the same slots as the fixed chart tooltip. */
export const chartHoverTooltip = /* @__PURE__ */ tv(
  { slots: chartHoverTooltipClasses },
  typeRoleMerge,
);
