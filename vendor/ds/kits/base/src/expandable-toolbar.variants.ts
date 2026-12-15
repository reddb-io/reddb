import { tv } from "./tv";

export const expandableToolbar = tv({
  slots: {
    root: "relative inline-flex shrink-0 text-foreground [--toolbar-size:max(var(--reddb-spatial-control-height-md),var(--reddb-spatial-target-min))]",
    surface: "inline-flex shrink-0 items-stretch overflow-clip bg-elevation-overlay-surface ring-1 ring-inset ring-muted",
    reveal: "grid motion-safe:transition-[grid-template-columns,opacity] motion-safe:duration-[var(--reddb-motion-slide-duration)] motion-safe:ease-[var(--reddb-easing-emphasized)]",
    row: "flex min-w-0 items-stretch overflow-clip",
    control: "size-[var(--toolbar-size)] min-h-[var(--reddb-spatial-target-min)] shrink-0 rounded-none px-0 hover:translate-y-0 focus-visible:-outline-offset-2 aria-pressed:bg-state-open",
    divider: "w-px shrink-0 bg-muted my-[var(--reddb-spatial-gap-sm)]",
  },
  variants: {
    radius: {
      theme: { surface: "rounded-lg" },
      square: { surface: "rounded-none" },
      pill: { surface: "rounded-full" },
    },
    side: {
      left: { surface: "flex-row-reverse", row: "flex-row-reverse" },
      right: { surface: "flex-row", row: "flex-row" },
    },
    mode: {
      overlay: { root: "h-[max(var(--reddb-spatial-control-height-md),var(--reddb-spatial-target-min))]", surface: "absolute top-0 z-[var(--reddb-layer-raised)] w-max" },
      push: {},
    },
    open: {
      true: { reveal: "grid-cols-[1fr] opacity-100", surface: "shadow-elevation-raised" },
      false: { reveal: "grid-cols-[0fr] opacity-0 pointer-events-none" },
    },
    pinned: { true: { surface: "ring-control-edge" } },
    cap: { left: {}, right: {}, both: {}, none: {} },
  },
  defaultVariants: { radius: "theme" },
  compoundVariants: [
    { radius: "theme", cap: "left", class: { control: "rounded-l-lg" } },
    { radius: "theme", cap: "right", class: { control: "rounded-r-lg" } },
    { radius: "theme", cap: "both", class: { control: "rounded-lg" } },
    { radius: "pill", cap: "left", class: { control: "rounded-l-full" } },
    { radius: "pill", cap: "right", class: { control: "rounded-r-full" } },
    { radius: "pill", cap: "both", class: { control: "rounded-full" } },
    { mode: "overlay", side: "left", class: { surface: "right-0" } },
    { mode: "overlay", side: "right", class: { surface: "left-0" } },
  ],
});
