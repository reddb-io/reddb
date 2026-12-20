import type { Tone } from "@reddb-io/design-system/base";
import type { ToolbarItem } from "../../composites/command-surfaces.behavior";
import type { NavigationStatus } from "../../composites/navigation.behavior";
import type { SidebarPanelSize } from "../../composites/sidebar-panel.variants";

/** Portable SidebarPanel properties shared by native adapters. */
export interface SidebarPanelContract {
/** Visible panel heading and accessible region name. */
    title: string;
    /** A short line under the title in the eyebrow role, uppercase and tracked wide, such as the section the panel lists. */
    eyebrow?: string;
    /** Visually hide the title when the controls lead the panel. The heading and region remain named. */
    titleHidden?: boolean;
    /** Insets and the heading's type, relative to Density: `xs`, `sm`, `md` (the default) or `lg`. */
    size?: SidebarPanelSize;
    /** Add a collapsible, resizable inline-end edge for a start-side menu in a flex or auto-width track. */
    resizable?: boolean;
    /** The panel's ground: `base`, a working pane on the page beside the editor, or `sunken`, chrome with the rail. Unset, it is `base` in an Application region and `sunken` elsewhere. */
    surface?: "base" | "sunken";
/** Optional header notification count or short text. Numeric counts above 99 display 99+ while retaining the exact accessible count. */
    badge?: number | string;
/** Complete accessible notification description. */
    badgeLabel?: string;
/** Semantic notification tone. Defaults to neutral. */
    badgeTone?: Tone;
/** Application-owned presence or health shown beside the heading. */
    status?: NavigationStatus;
/** Commands beside the title, such as New or Hide menu. Glyphs without a label stay quiet and collapse into More when they do not fit. */
    headerItems?: readonly ToolbarItem[];
/** Commands at the foot of the panel: any mix of actions, toggles and links. They stay visible while the body scrolls and collapse into More when they do not fit. */
    footerItems?: readonly ToolbarItem[];
/** Name of the menu that holds commands that do not fit. Defaults to More. */
    moreLabel?: string;
/** Heading outline depth, independent of its compact visual size. */
    headingLevel?: 2 | 3 | 4 | 5 | 6;
/** Optional contextual back destination. No back control is rendered without it. */
    backHref?: string;
/** Visible name for the contextual back link. */
    backLabel?: string;
}
