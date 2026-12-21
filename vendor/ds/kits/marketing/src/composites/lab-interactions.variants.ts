import { tv } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";

export const flipCard = tv({
  slots: {
    root: "grid min-w-0 gap-[var(--reddb-spatial-gap-md)] font-sans text-body text-foreground",
    viewport: "[perspective:80rem]",
    turn: "grid [transform-style:preserve-3d] motion-safe:transition-transform motion-safe:duration-200 motion-safe:ease-out motion-reduce:transform-none",
    face: "min-w-0 [grid-area:1/1] [backface-visibility:hidden] motion-reduce:transform-none",
    surface: "h-full",
    controls: "flex justify-end",
  },
}, typeRoleMerge);

export const perspectiveCarousel = tv({
  slots: {
    root: "@container/perspective-carousel w-full min-w-0 font-sans text-body text-foreground",
    viewport: "grid overflow-hidden py-[var(--reddb-spatial-inset-md)] px-[var(--reddb-spatial-inset-md)] [perspective:80rem] @xl/perspective-carousel:px-[12%]",
    slide: "min-w-0 [transform:var(--perspective-slide-transform)] [grid-area:1/1] [backface-visibility:hidden] motion-safe:transition-[transform,opacity] motion-safe:duration-200 motion-safe:ease-out motion-reduce:transform-none",
    surface: "h-full shadow-elevation-raised",
    empty: "m-0 p-[var(--reddb-spatial-inset-md)] text-body text-ink-muted",
  },
}, typeRoleMerge);
