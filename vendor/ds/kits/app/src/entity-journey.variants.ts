import { tv } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
export const entityJourney = tv(
  {
    slots: {
      root: "@container/entity-journey w-full min-w-0 text-foreground",
      list: "m-0 grid min-w-0 list-none grid-cols-1 gap-[var(--reddb-spatial-gap-sm)] p-0 @lg/entity-journey:grid-cols-[repeat(auto-fit,minmax(min(100%,calc(var(--reddb-spatial-control-height-md)*4)),1fr))]",
      // Side by side, a step stacks its marker over its text, as a stepper
      // does: beside the marker, a 4-column journey left the label and status
      // too little width to keep a word whole.
      stage:
        "min-w-0 @lg/entity-journey:row-span-5 @lg/entity-journey:grid @lg/entity-journey:grid-rows-subgrid",
      item: "flex h-full w-full min-w-0 items-start @lg/entity-journey:row-span-5 @lg/entity-journey:grid @lg/entity-journey:grid-cols-[minmax(0,1fr)] @lg/entity-journey:grid-rows-subgrid gap-[var(--reddb-spatial-gap-sm)] rounded-[var(--reddb-radius-md)] border border-transparent p-[var(--reddb-spatial-inset-sm)] text-start transition-[transform,scale] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] active:scale-[var(--reddb-motion-press-scale)] reddb-press-reach aria-pressed:border-foreground aria-pressed:bg-state-selected",
      marker:
        "flex size-[var(--reddb-spatial-control-height-sm)] shrink-0 items-center justify-center rounded-full border border-control-edge text-caption numeric",
      body: "grid min-w-0 flex-1 grid-cols-[minmax(0,1fr)] @lg/entity-journey:col-start-1 @lg/entity-journey:row-span-4 @lg/entity-journey:grid-rows-subgrid gap-[var(--reddb-spatial-gap-sm)] wrap-break-word",
      label: "text-body font-medium",
      note: "text-caption text-ink-muted empty:hidden @lg/entity-journey:empty:block",
      status: "text-caption text-ink-muted",
      elapsed:
        "text-caption numeric text-ink-muted empty:hidden @lg/entity-journey:empty:block",
    },
    variants: {
      state: {
        complete: { marker: "bg-foreground text-background border-foreground" },
        current: { marker: "border-2 border-foreground font-bold" },
        upcoming: { marker: "text-ink-muted" },
        blocked: {
          marker:
            "text-feedback-warning-foreground border-feedback-warning-foreground",
        },
        failed: {
          marker:
            "text-feedback-danger-foreground border-feedback-danger-foreground",
        },
        skipped: { marker: "text-ink-muted border-dashed" },
      },
    },
  },
  typeRoleMerge,
);
