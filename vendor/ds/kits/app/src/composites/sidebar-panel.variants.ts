import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { sidebarPanelSpec } from "./sidebar-panel.spec-recipe";

// The Spec (packages/catalogue/specs/app/sidebar-panel.spec.json) owns the
// panel's insets, the heading's type and the four sizes, so GPUI draws the
// same panel. This module adds the web-only parts: the resizable dock, the
// edges between toolbar, body and footer, the ground and the header tools.
export const sidebarPanel = tv({
  extend: sidebarPanelSpec,
  slots: {
    dock: "relative flex h-full min-h-0 w-0 max-w-full shrink-0 text-foreground",
    content: "grid min-h-0 min-w-0 flex-1 grid-rows-[minmax(0,1fr)]",
    // The seam takes no layout width. Only the tab and resize hit area accept input.
    edge: "pointer-events-none absolute inset-y-0 end-0 z-[var(--reddb-layer-sticky)] flex w-0 flex-col items-center pt-[var(--reddb-spatial-inset-sm)]",
    toggle: "group/disclosure pointer-events-auto grid w-[var(--reddb-spatial-target-min)] min-h-[var(--reddb-spatial-target-min)] shrink-0 place-items-center rounded-sm p-0 hover:bg-transparent active:bg-transparent",
    tab: [
      "grid place-items-center rounded-sm border border-muted bg-elevation-base-surface shadow-sm",
      "w-[calc(var(--reddb-spatial-icon-size-sm)*1.5)] aspect-[9/16]",
      "group-hover/disclosure:border-control-edge group-hover/disclosure:bg-elevation-raised-surface group-active/disclosure:bg-elevation-sunken-surface",
    ].join(" "),
    grip: [
      "pointer-events-auto relative min-h-0 w-[var(--reddb-spatial-gap-lg)] flex-1 touch-none cursor-col-resize select-none pointer-coarse:w-[var(--reddb-spatial-target-min)]",
      "before:absolute before:inset-y-0 before:start-1/2 before:w-px hover:before:bg-control-edge active:before:bg-foreground focus-visible:before:bg-focus",
    ].join(" "),
    toggleIcon: "rtl:-scale-x-100",
    // Keep the original slots for consumers using a fixed left arrow.
    hideIcon: "rtl:-scale-x-100",
    showIcon: "-scale-x-100 rtl:scale-x-100",
    root: "min-h-0",
    toolbar: "border-b border-muted",
    header: "",
    lead: "",
    title: "m-0 wrap-break-word",
    eyebrow: "m-0 truncate uppercase",
    actions: "ms-auto flex shrink-0 items-center gap-[var(--reddb-spatial-gap-sm)]",
    controls: "",
    body: "min-h-0",
    // Four glyphs fit beside a title before the rest moves into More.
    headerTools: "min-w-0 shrink justify-end",
    footer: "border-t border-muted",
    footerRow: "flex min-w-0 items-center gap-[var(--reddb-spatial-gap-md)]",
    footerTools: "min-w-0 flex-1",
  },
  variants: {
    /** The panel's ground (sidebarPanelSurface resolves the unset default). */
    surface: {
      base: { dock: "bg-elevation-base-surface", root: "bg-elevation-base-surface" },
      sunken: { dock: "bg-elevation-sunken-surface", root: "bg-elevation-sunken-surface" },
    },
    controlsFirst: {
      true: {
        header: "sr-only",
        controls: "pt-[var(--reddb-spatial-inset-sm)] pe-[max(var(--reddb-spatial-inset-md),var(--reddb-spatial-target-min)/2)]",
      },
    },
  },
  defaultVariants: { size: "md", surface: "sunken" },
}, typeRoleMerge);

export type SidebarPanelVariants = VariantProps<typeof sidebarPanel>;
/** The panel's size, relative to Density: `xs`, `sm`, `md` (the default) or `lg`. */
export type SidebarPanelSize = NonNullable<SidebarPanelVariants["size"]>;
export const SIDEBAR_PANEL_SIZES = ["xs", "sm", "md", "lg"] as const satisfies readonly SidebarPanelSize[];
