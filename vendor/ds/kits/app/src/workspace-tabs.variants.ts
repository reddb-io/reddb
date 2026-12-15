import { tv } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";
export const workspaceTabsAppearance = tv(
  {
    slots: {
      root: "@container/workspace-tabs w-full flex min-h-0 flex-col min-w-0 text-foreground",
      header: "flex min-w-0 shrink-0 border-b border-elevation-base-border bg-elevation-sunken-surface",
      create: "shrink-0 self-center mx-[var(--reddb-spatial-inset-sm)]",
      frame: "grid min-w-0 max-w-full overflow-x-auto",
      list: "col-span-full row-start-1 grid min-w-0 grid-cols-subgrid",
      trigger:
        "relative flex min-h-[var(--reddb-spatial-control-height-md)] max-w-[calc(var(--reddb-spatial-control-height-md)*8)] min-w-[var(--reddb-spatial-target-min)] items-center justify-start gap-[var(--reddb-spatial-gap-sm)] rounded-t-[var(--reddb-radius-sm)] border-e border-e-elevation-base-border border-b-2 border-b-transparent px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-inset-sm)] text-body text-start whitespace-nowrap transition-[transform,scale] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] active:scale-[var(--reddb-motion-press-scale)] aria-selected:border-foreground aria-selected:bg-state-selected aria-selected:font-medium disabled:opacity-50",
      status: "inline-flex shrink-0 items-center text-caption text-ink-muted",
      // A closable tab is two neighbouring grid cells, the trigger and its
      // close cell, so the two targets never share a hit area. The close cell
      // continues the tab's selected fill, bottom edge and divider.
      close:
        "row-start-1 flex items-center self-stretch border-e border-e-elevation-base-border border-b-2 border-b-transparent data-[selected]:border-b-foreground data-[selected]:bg-state-selected",
      closeButton:
        "w-[var(--reddb-spatial-control-height-sm)] min-w-[var(--reddb-spatial-target-min)]",
      panel:
        "min-h-0 min-w-0 flex-1 p-[var(--reddb-spatial-inset-md)] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
      empty: "m-0 p-[var(--reddb-spatial-inset-md)] text-body text-ink-muted",
    },
    variants: {
      withClose: {
        true: {
          trigger: "rounded-e-none border-e-0",
        },
      },
    },
  },
  typeRoleMerge,
);
