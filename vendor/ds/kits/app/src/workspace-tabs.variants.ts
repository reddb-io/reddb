import { tv } from "@reddb-io/design-system/base/recipes";
import { BUTTON_STILL, typeRoleMerge } from "@reddb-io/design-system/base/recipes";

import { workspaceTabsSpec } from "./composites/workspace-tabs.spec-recipe";

/**
 * WorkspaceTabs from its Spec (the header band, each size's tab height, inset, gap and
 * type, the status ink, the panel and the empty line), plus what only the web draws: the
 * scrolling grid that pairs each tab with its close cell, the selected fill, the 2px
 * rail and divider each pair shares, and the close button's width at each size.
 */
export const workspaceTabsAppearance = tv(
  {
    extend: workspaceTabsSpec,
    slots: {
      root: "@container/workspace-tabs",
      header: "",
      create: "shrink-0 self-center mx-[var(--reddb-spatial-inset-sm)]",
      frame: "grid min-w-0 max-w-full overflow-x-auto",
      list: "col-span-full row-start-1 grid min-w-0 grid-cols-subgrid",
      // The Spec's min height includes the rail, as GPUI's row does.
      trigger:
        "relative max-w-[calc(var(--reddb-spatial-control-height-md)*8)] rounded-t-[var(--reddb-radius-sm)] border-e border-e-elevation-base-border border-b-2 border-b-transparent text-start whitespace-nowrap transition-[transform,scale] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] active:scale-[var(--reddb-motion-press-scale)] reddb-press-reach aria-selected:border-foreground aria-selected:bg-state-selected aria-selected:font-medium disabled:opacity-50",
      status: "",
      // A closable tab is two neighbouring grid cells, the trigger and its
      // close cell, so the two targets never share a hit area. The close cell
      // continues the tab's selected fill, bottom edge and divider.
      close:
        "row-start-1 flex items-center self-stretch border-e border-e-elevation-base-border border-b-2 border-b-transparent data-[selected]:border-b-foreground data-[selected]:bg-state-selected",
      // The close cell stays with its tab: it squashes when pressed but never lifts.
      closeButton: `min-w-[var(--reddb-spatial-target-min)] ${BUTTON_STILL}`,
      panel: "focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
      empty: "m-0",
    },
    variants: {
      size: {
        xs: { closeButton: "w-[var(--reddb-spatial-control-height-2xs)]" },
        sm: { closeButton: "w-[var(--reddb-spatial-control-height-xs)]" },
        md: { closeButton: "w-[var(--reddb-spatial-control-height-sm)]" },
        lg: { closeButton: "w-[var(--reddb-spatial-control-height-md)]" },
      },
      withClose: {
        true: {
          trigger: "rounded-e-none border-e-0",
        },
      },
    },
  },
  typeRoleMerge,
);
