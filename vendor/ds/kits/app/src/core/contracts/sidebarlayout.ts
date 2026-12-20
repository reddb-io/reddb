import type { StackGap } from "@reddb-io/design-system/base";
import type { SidebarSide } from "../../composites/sidebar-layout.variants";
import type { PrimaryNavigationItem } from "../../composites/navigation.behavior";
import type { ToolbarItem } from "../../composites/command-surfaces.behavior";

import type { SidebarRailSizing } from "./sidebarrail";

/** Portable SidebarLayout properties shared by native adapters. */
export interface SidebarLayoutContract {
/** Logical edge occupied by the complementary landmark. */
    side?: SidebarSide;
/** Accessible name that distinguishes this complementary landmark. */
    sidebarLabel?: string;
/**
     * Id of the main region, the skip link's focus target. Defaults to `main-content` while the
     * region is the page's `<main>`; a region inside an ApplicationShell takes no id unless given
     * one, so it never duplicates the shell's.
     */
    mainId?: string;
/**
     * Whether the main region renders the page's `<main>` landmark. Defaults to `true`, or to
     * `false` inside an ApplicationShell, which owns `<main>`; the region is then a plain `div`.
     */
    main?: boolean;
/** Allow primary navigation to become a mobile bottom dock. Defaults to true in navigation mode; false keeps the rail vertical. Workspace rail snippets are unaffected. */
    dockable?: boolean;
/** Primary page sections: href entries navigate, entries without href open sidebar, and entries with both href and menu do both. Choosing the open section again folds its menu away. On wide screens renders a rail, on mobile a bottom bar. Workspace rails can keep using the rail snippet. */
    navigation?: readonly PrimaryNavigationItem[];
/** Notices, settings, the account and other product-wide entries. They look like `navigation` at the foot of the rail, below a divider, and follow it in the mobile bar's More menu. */
    footerNavigation?: readonly PrimaryNavigationItem[];
/** Current primary destination, owned by the application. Required when navigation is supplied: it names one navigation item, or a `menuFooterItems` entry such as Settings, which marks nothing in the rail or the dock. Opening a section never changes it. */
    currentId?: string;
/** Draw the open section's name above its menu. Defaults to true; set false when the sidebar content brings its own heading, as SidebarPanel and FilterPanel do. */
    menuHeading?: boolean;
/** Accessible name of the primary navigation. Defaults to Main navigation. */
    navigationLabel?: string;
/** Show each primary rail destination label below its icon or initials. Mobile dock labels remain visible independently. */
    showRailLabels?: boolean;
/** Local sizing forwarded to the built-in primary SidebarRail; overrides Density per field. A caller-supplied rail snippet owns its sizing directly. */
    railSizing?: SidebarRailSizing;
/** Visible name of the overflow menu when more than five primary items are supplied. Defaults to More. */
    moreLabel?: string;
/** Externally bindable visibility of the compact navigation rail. */
    railOpen?: boolean;
/** Externally bindable visibility of the sidebar panel on mobile. */
    panelOpen?: boolean;
/** Vertical rhythm inside both landmarks. Defaults to the layout tier's `layout-md`. */
    gap?: StackGap;
/** Accessible name of the secondary panel, the second surface opposite the rail. Defaults to Secondary panel. Navigation mode only. */
    secondaryPanelLabel?: string;
/** Externally bindable visibility of the secondary panel. Defaults to false. From the `lg` step it is a column beside the main region; below it, a drawer from the opposite edge. */
    secondaryPanelOpen?: boolean;
/** Accessible name of the bottom panel, such as a terminal or a log. Defaults to Bottom panel. Navigation mode only. */
    bottomPanelLabel?: string;
/** Externally bindable visibility of the bottom panel. Defaults to false. From the `md` step it docks at the foot of the main column; below it, a sheet from the bottom edge. */
    bottomPanelOpen?: boolean;
/** Permanent commands at the foot of the side menu, such as Settings, drawn as a toolbar on the desktop panel and the phone menu. On a phone the menu ends above the dock, so they stay visible. Navigation mode only. */
    menuFooterItems?: readonly ToolbarItem[];
}

/**
 * The frame's location and commands, handed to a caller-owned `header`. With a header the title
 * row is not drawn: the breadcrumb lives on the highest row, so the header places these.
 */
export interface SidebarLayoutHeaderContext<Content> {
  /** Where the person is: the caller's `pageTitle`, usually a Breadcrumbs and the page's heading. */
  pageTitle?: Content;
  /** The caller's `tools`: commands at the end of the frame, such as the panel toggles. */
  tools?: Content;
}
