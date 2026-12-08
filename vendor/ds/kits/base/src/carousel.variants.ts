// Carousel's token-only appearance seam; Button owns control appearance and
// the component owns rotation and slide semantics.
import { tv, type VariantProps } from "tailwind-variants";
import { typeRoleMerge } from "./type-roles";

export const carousel = tv({
  slots: {
    root: "relative min-w-0",
    viewport: "overflow-hidden rounded-md",
    slide: "min-w-0",
    controls: [
      "mt-[var(--reddb-spatial-gap-sm)] flex flex-wrap items-center justify-between",
      "gap-[var(--reddb-spatial-gap-sm)]",
    ].join(" "),
    position: "text-body text-foreground",
    rotation: "ms-auto",
  },
}, typeRoleMerge);

export type CarouselVariants = VariantProps<typeof carousel>;
