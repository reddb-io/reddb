import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

import { SIDEBAR_NAVIGATION_SPEC_SIZE_OPTIONS, sidebarNavigationSpec } from "./sidebar-navigation.spec-recipe";

/**
 * SidebarNavigation from its Spec (the sunken plane, the eyebrow heading, the list's gap,
 * and each size's row height, inset, glyph pairing and type role), plus what only the
 * web draws: the plane's edge colour, the heading's case and spacing, the toolbar, and
 * the list's reset and grouped rule. The list is content, so it casts no shadow, and in
 * a SidebarPanel it takes the panel's ground: either would draw it as a box in the panel.
 */
export const sidebarNavigation = tv({
  extend: sidebarNavigationSpec,
  slots: {
    root: "border-elevation-sunken-border in-data-sidebar-panel:bg-transparent",
    heading: "uppercase mb-[var(--reddb-spatial-gap-sm)] not-first:mt-[var(--reddb-spatial-inset-sm)]",
    toolbar: "flex min-w-0 items-center justify-between gap-[var(--reddb-spatial-gap-sm)] border-b border-muted pb-[var(--reddb-spatial-inset-sm)] mb-[var(--reddb-spatial-layout-gap-sm)]",
    list: "m-0 list-none p-0",
    // A block-level row: NavItem's own `inline-flex` would sit on the <li>'s line
    // box, whose strut grows the entry past the row beside a glyph (25.5px around a
    // 24px row at Tiny), so the rows would drift off the token pitch. The Spec's
    // size sets the row's height, inset, glyph pairing and type over NavItem's own.
    item: "",
  },
  variants: { grouped: { true: { list: "border-s border-muted" } } },
}, typeRoleMerge);

export type SidebarNavigationVariants = VariantProps<typeof sidebarNavigation>;

/** SidebarNavigation's row sizes, from its Component Spec. */
export const SIDEBAR_NAVIGATION_SIZES = SIDEBAR_NAVIGATION_SPEC_SIZE_OPTIONS;
export type SidebarNavigationSize = (typeof SIDEBAR_NAVIGATION_SIZES)[number];
