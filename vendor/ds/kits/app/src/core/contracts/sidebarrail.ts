import type { SidebarRailItem } from "../sidebar-rail";
import type { SidebarRailIndicator, SidebarRailSize } from "../../composites/sidebar-rail.variants";

/** Local CSS-pixel overrides. Omitted values keep inheriting Density. */
export interface SidebarRailSizing {
    /** Item size in CSS pixels, independent of Density. In labelled tiles this sizes the face. The pointer-target floor still applies (24px fine, 44px coarse). */
    itemSize?: number;
    /** Width-to-height proportion for uniform rectangular labelled tiles (e.g. `4/3`, `3/2`, `1`). Defaults to `4/3` so every tile in the rail shares the exact same height across 1- and 2-line labels. */
    itemAspect?: number;
    /** Glyph size in CSS pixels, independent of Density; constrained to fit the item. */
    iconSize?: number;
    /** Space between destinations and direct children of the top/bottom regions in CSS pixels; zero is valid and explicit values win. Defaults to Density gap-md for icons, Density gap-lg when labels are visible. */
    itemGap?: number;
    /** Space between the icon/initials and its visible label in CSS pixels; zero is valid. Omitted, labelled items use Density gap-sm. */
    labelGap?: number;
    /** Requested rail width in CSS pixels. Grows only when needed to fit the item, padding and pointer-target floor. */
    railWidth?: number;
    /** Rail inset in CSS pixels; zero is valid. Defaults to Density inset-sm. */
    railPadding?: number;
    /** Label and fallback-initial font size in CSS pixels. Omitted, typography keeps its Theme role. */
    labelSize?: number;
}

/** Portable SidebarRail properties shared by native adapters. */
export interface SidebarRailContract extends SidebarRailSizing {
/** Accessible name for this navigation landmark. */
    label: string;
/** Caller-owned actions, organizations, and optional add affordance. */
    items: readonly SidebarRailItem[];
/** Notices, settings, the account and other product-wide entries, drawn exactly like `items` at the foot of the rail, below a divider. They share `currentId`, the roving focus and the selection callback. */
    footerItems?: readonly SidebarRailItem[];
/** Caller-owned current identity; SidebarRail never changes it. */
    currentId?: string;
/** Rail width, tile and icon, relative to Density: `xs`, `sm`, `md` (the default) or `lg`. Each size draws its tile one control size above the rail's own. Labelled tiles keep their per-Density geometry. */
    size?: SidebarRailSize;
/** How the current destination is marked: `bar` (the default), the selection fill with a start bar, or `tint`, the raised ground and the glyph in the brand ink with no bar, on a tile that fills the rail less its gap each side. */
    indicator?: SidebarRailIndicator;
/** Show the destination label below its icon or initials. The rail widens and long labels wrap; defaults to icon-only. A rail too short for its labelled tiles draws icons alone until it is taller again; every tile keeps its accessible name and tooltip. */
    showLabels?: boolean;
}
