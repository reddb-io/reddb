// Rating's option shape and token-only appearance seam. The radios are visually
// hidden, so the marks carry their state: focus, disabled, and the danger
// foreground while the group has an error.
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const rating = tv({
  slots: {
    root: "min-w-0",
    list: "flex flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)]",
    // A flex box, so the icon mark is a flex item and adds no text line box around it.
    option: "relative flex cursor-pointer text-foreground has-disabled:cursor-not-allowed",
    control: "peer sr-only",
    mark: [
      "inline-flex h-[var(--reddb-spatial-control-height-sm)] min-w-[var(--reddb-spatial-control-height-sm)]",
      "items-center justify-center text-foreground peer-aria-invalid:text-feedback-danger-foreground",
      "transition-[transform,scale] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] hover:scale-[calc(1+(1-var(--reddb-motion-press-scale))*4)] active:scale-[var(--reddb-motion-press-scale)] reddb-press-reach",
      "peer-focus-visible:outline-2 peer-focus-visible:outline-offset-2 peer-focus-visible:outline-focus",
      "peer-disabled:cursor-not-allowed peer-disabled:opacity-50",
    ].join(" "),
    output: "text-label font-regular numeric text-ink-muted",
  },
}, typeRoleMerge);

export type RatingVariants = VariantProps<typeof rating>;
