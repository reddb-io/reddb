import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";

/** Token-only rail appearance; SidebarRail.svelte owns focus and selection emission. */
export const sidebarRail = tv({
  slots: {
    root: [
      "flex h-full min-h-0 w-[calc(var(--reddb-spatial-control-height-md)+2*var(--reddb-spatial-inset-sm))] min-w-[calc(var(--reddb-spatial-control-height-md)+2*var(--reddb-spatial-inset-sm)+1px)] shrink-0 flex-col items-center",
      "gap-[var(--reddb-spatial-gap-sm)] border-e border-elevation-sunken-border bg-elevation-sunken-surface shadow-elevation-sunken",
      "px-[var(--reddb-spatial-gap-sm)] py-[var(--reddb-spatial-inset-sm)] text-foreground",
    ].join(" "),
    region: "flex w-full shrink-0 flex-col items-center gap-[var(--reddb-spatial-gap-md)]",
    // A classic scrollbar must not consume the icon's whole column and create
    // a second horizontal scrollbar. Wheel, touch and roving focus still
    // scroll this compact rail; ordinary content panels retain their scrollbar.
    middle: "min-h-0 w-[calc(100%+2*var(--reddb-spatial-gap-md))] flex-1 -mx-[var(--reddb-spatial-gap-md)] px-[var(--reddb-spatial-gap-md)] py-[var(--reddb-spatial-gap-sm)] overflow-x-hidden overflow-y-auto [scrollbar-width:none]",
    badgeAnchor: "static [--reddb-composition-indicator-top:0px] [--reddb-composition-indicator-end:0px] [--reddb-composition-indicator-x:22%] [--reddb-composition-indicator-y:22%]",
    statusAnchor: "size-full items-center justify-center [--reddb-composition-indicator-x:0px] [--reddb-composition-indicator-y:0px]",
    badge: "h-auto min-h-[var(--reddb-spatial-icon-size-md)] min-w-[var(--reddb-spatial-icon-size-md)] justify-center rounded-full px-[var(--reddb-spatial-gap-sm)] py-0 text-caption leading-tight numeric",
    face: "inline-flex size-full shrink-0 items-center justify-center",
    // A label longer than the rail hyphenates (in the document's language)
    // and stops at two lines; the item's accessible name and tooltip carry
    // it in full (ADR 0053).
    label: "order-last line-clamp-2 max-w-full whitespace-normal hyphens-auto wrap-break-word text-balance text-center text-caption leading-tight",
    divider: "mb-[var(--reddb-spatial-gap-md)]",
    list: "m-0 flex w-full list-none flex-col items-center gap-[var(--reddb-spatial-gap-md)] p-0",
    // The selected destination wears the shared selection language: neutral
    // surface, foreground ink, and a 2px ink start-edge bar (wave 6A) — never a red
    // outline. Every item carries the transparent edge so selection moves
    // nothing (DESIGN.md, "Interactive states").
    item: [
      "relative aspect-square min-h-[var(--reddb-spatial-control-height-lg)] w-full shrink-0 overflow-visible rounded-md border-0 border-s-2 border-e-2 border-transparent p-0",
      "transition-[transform,scale] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] active:scale-[var(--reddb-motion-press-scale)]",
      "text-label text-ink-muted hover:bg-state-hover hover:text-foreground",
      "aria-pressed:border-s-foreground aria-pressed:bg-state-selected aria-pressed:text-foreground aria-[current]:border-s-foreground aria-[current]:bg-state-selected aria-[current]:text-foreground",
      "aria-pressed:hover:bg-state-selected aria-[current]:hover:bg-state-selected",
      // Focus is the ink focus outline every DS control draws (ADR 0023),
      // drawn inside the item: the middle region scrolls, and the rail's
      // content box is exactly one item wide, so an outline outside the item
      // would be clipped on both sides by the scroll region.
      "focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-focus",
    ].join(" "),
    fallback: "inline-flex size-full items-center justify-center",
  },
  variants: {
    labelled: {
      false: {},
      true: {
        // Uniform rectangular tiles driven by Density tokens and `--rail-tile-aspect`
        // (default `4/3`, configurable via `itemAspect`). Computing one height on
        // the rail keeps 1-line and 2-line destinations the exact same height.
        // Under `data-density="tiny"`, the Theme layer collapses labelled rails
        // to square icon-only tiles sized by the available column width.
        root: [
          "[--rail-width:calc(var(--reddb-spatial-control-height-md)*2+2*var(--reddb-spatial-inset-md))]",
          "[--rail-tile-aspect:1.3333]",
          "[--rail-tile-width:calc(var(--rail-width)-2*var(--reddb-spatial-gap-sm))]",
          "[--reddb-composition-rail-tile-height:calc(var(--rail-tile-width)/var(--rail-tile-aspect))]",
          "w-[var(--rail-width)] min-w-[calc(var(--rail-width)+1px)] px-[var(--reddb-spatial-gap-sm)] text-caption",
        ].join(" "),
        item: "aspect-auto h-[var(--reddb-composition-rail-tile-height,var(--reddb-spatial-control-height-md))] min-h-[var(--reddb-spatial-control-height-md)] w-full flex-col justify-center gap-[var(--reddb-spatial-gap-sm)] px-[var(--reddb-spatial-gap-sm)] py-[var(--reddb-spatial-gap-sm)]",
        face: "h-auto min-h-[var(--reddb-spatial-icon-size-lg)] w-full",
        // The button's inline borders already inset the badge by 2px.
        // Match that inset on top and let logical end follow LTR or RTL.
        badgeAnchor: "static [--reddb-composition-indicator-end:0px] [--reddb-composition-indicator-top:2px] [--reddb-composition-indicator-x:0px] [--reddb-composition-indicator-y:0px]",
        region: "gap-[var(--reddb-spatial-gap-lg)]",
        list: "gap-[var(--reddb-spatial-gap-lg)] [--reddb-composition-tooltip-width:100%]",
      },
    },
  },
  defaultVariants: { labelled: false },
}, typeRoleMerge);

export type SidebarRailVariants = VariantProps<typeof sidebarRail>;
