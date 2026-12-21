import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { BUTTON_STILL, typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import { sidebarRailSpec } from "./sidebar-rail.spec-recipe";

// The Spec (packages/catalogue/specs/app/sidebar-rail.spec.json) owns the
// rail's width, its tile and glyph squares and the four sizes, so GPUI draws
// the same rail. This module adds the web-only parts: the edge, the scrolling
// middle region, the badge anchors, selection and focus, and labelled tiles.
/** Token-only rail appearance; SidebarRail.svelte owns focus and selection emission. */
export const sidebarRail = tv({
  extend: sidebarRailSpec,
  slots: {
    // An icon rail is one control across at the stop's own height, and never
    // narrower than a touch target with its gutters: 48px under a mouse at
    // Compact, 52px under touch.
    root: "min-h-0 border-e border-elevation-sunken-border shadow-elevation-sunken",
    region: "",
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
    // it in full.
    label: "order-last line-clamp-2 max-w-full whitespace-normal hyphens-auto wrap-break-word text-balance text-center text-caption leading-tight",
    divider: "mb-[var(--reddb-spatial-gap-md)]",
    list: "m-0 list-none p-0",
    // The tile is a square on a control role, centred in the rail's column.
    entry: "flex w-full justify-center",
    // Every item carries the transparent edge so selection moves nothing
    // (DESIGN.md, "Interactive states"). The current destination merges the
    // Spec's `current` slot over its item: see `indicator` below.
    item: [
      "relative overflow-visible border-0 border-s-2 border-e-2 border-transparent p-0",
      "hover:bg-state-hover hover:text-foreground",
      // A rail tile squashes when pressed but never lifts (BUTTON_STILL).
      BUTTON_STILL,
      // Focus is the ink focus outline every DS control draws,
      // drawn inside the item: the middle region scrolls, and the rail's
      // content box is exactly one item wide, so an outline outside the item
      // would be clipped on both sides by the scroll region.
      "focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-focus",
    ].join(" "),
    fallback: "inline-flex size-full items-center justify-center",
    // The Spec's ground and ink for the current destination; `indicator` adds the rest.
    current: "",
    // The current destination's icon: `tint` draws it in the brand ink, a non-text mark.
    currentGlyph: "",
  },
  variants: {
    // The current destination. `bar` wears the shared selection language:
    // neutral surface, foreground ink and a 2px ink start-edge bar, never a red
    // outline. `tint` draws no bar: the raised ground and the icon in the brand
    // ink (Spec `currentGlyph`); initials are copy and keep the foreground ink.
    // Either holds its ground under the pointer.
    indicator: {
      bar: { current: "border-s-foreground hover:bg-state-selected hover:text-foreground" },
      tint: { current: "hover:bg-elevation-raised-surface hover:text-foreground" },
    },
    labelled: {
      false: {},
      true: {
        // Uniform rectangular tiles driven by Density tokens and `--rail-tile-aspect`
        // (default `4/3`, configurable via `itemAspect`). Computing one height on
        // the rail keeps 1-line and 2-line destinations the exact same height.
        // Under `data-density="tiny"`, the Theme layer collapses labelled rails
        // to square icon-only tiles sized by the available column width.
        root: [
          // Drawn from the stop's own control height, which the touch floor does not raise.
          "[--rail-width:calc(var(--reddb-composition-rail-unit,var(--reddb-spatial-control-height-md))*2+2*var(--reddb-spatial-inset-md))]",
          "[--rail-tile-aspect:1.3333]",
          "[--rail-tile-width:calc(var(--rail-width)-2*var(--reddb-spatial-gap-sm))]",
          "[--reddb-composition-rail-tile-height:calc(var(--rail-tile-width)/var(--rail-tile-aspect))]",
          "w-[var(--rail-width)] min-w-[calc(var(--rail-width)+1px)] px-[var(--reddb-spatial-gap-sm)] text-caption",
        ].join(" "),
        // Each tile asks for its whole height through the Tooltip's trigger,
        // so a divider above it adds to the entry rather than taking from the
        // tile. A rail shorter than its destinations takes that height back,
        // down to a control's height (44px under a coarse pointer); the middle
        // region scrolls only past that. The tile is a size container, so a
        // label that no longer fits gives way to the icon alone (theme.css,
        // `rail-tile`).
        entry: "justify-normal min-h-[var(--reddb-spatial-control-height-md)] shrink flex-col [--reddb-composition-tooltip-flex:0_1_var(--reddb-composition-rail-tile-height,var(--reddb-spatial-control-height-md))]",
        item: "aspect-auto h-auto min-h-0 flex-1 w-full flex-col justify-center gap-[var(--reddb-spatial-gap-sm)] px-[var(--reddb-spatial-gap-sm)] py-[var(--reddb-spatial-gap-sm)] [container-name:rail-tile] [container-type:size]",
        face: "h-auto min-h-[var(--reddb-spatial-icon-size-lg)] w-full",
        // The button's inline borders already inset the badge by 2px.
        // Match that inset on top and let logical end follow LTR or RTL.
        badgeAnchor: "static [--reddb-composition-indicator-end:0px] [--reddb-composition-indicator-top:2px] [--reddb-composition-indicator-x:0px] [--reddb-composition-indicator-y:0px]",
        list: "min-h-0 [--reddb-composition-tooltip-width:100%]",
      },
    },
  },
  defaultVariants: { size: "md", indicator: "bar", labelled: false },
}, typeRoleMerge);

export type SidebarRailVariants = VariantProps<typeof sidebarRail>;
/** The rail's size, relative to Density: `xs`, `sm`, `md` (the default) or `lg`. */
export type SidebarRailSize = NonNullable<SidebarRailVariants["size"]>;
export const SIDEBAR_RAIL_SIZES = ["xs", "sm", "md", "lg"] as const satisfies readonly SidebarRailSize[];
/** How the current destination is marked: `bar` (the default) or `tint`. */
export type SidebarRailIndicator = NonNullable<SidebarRailVariants["indicator"]>;
export const SIDEBAR_RAIL_INDICATORS = ["bar", "tint"] as const satisfies readonly SidebarRailIndicator[];

/** A destination's classes: its item, with the Spec's `current` merged over it when it is the current one. */
export function sidebarRailItemClass(
  styles: { item: (props?: { class?: string }) => string; current: () => string },
  current: boolean,
): string {
  return styles.item({ class: current ? styles.current() : undefined });
}

/** A destination icon's classes: its glyph, with the Spec's `currentGlyph` mark merged over it when it is the current one. Initials take the glyph alone. */
export function sidebarRailGlyphClass(
  styles: { glyph: (props?: { class?: string }) => string; currentGlyph: () => string },
  current: boolean,
): string {
  return styles.glyph({ class: current ? styles.currentGlyph() : undefined });
}
