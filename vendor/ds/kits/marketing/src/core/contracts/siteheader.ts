import type { MegamenuGroup, MegamenuPrimaryAction } from "../models/megamenu";
import type { SiteHeaderItem, SiteHeaderVariant } from "../models/siteheader";
/** Portable SiteHeader properties shared by native adapters. */
export interface SiteHeaderContract {
    /** Destinations displayed by the canonical navigation contract. */
    items?: readonly SiteHeaderItem[];
    /** Heavy-marketing link columns shared by desktop and mobile navigation. */
    groups?: readonly MegamenuGroup[];
    /** Heavy-marketing affirmative action, including analytics attributes. */
    primaryAction?: MegamenuPrimaryAction;
    /** Expand-only heavy-marketing arrangement. */
    variant?: SiteHeaderVariant;
    /** Accessible name for the header navigation, and the title of its drawer. */
    label?: string;
    /** Open navigation section, bindable by controlled consumers. */
    value?: string;
    /**
         * Milliseconds the pointer rests on a navigation trigger before its flyout opens, passed to the
         * Megamenu. Defaults to `200`.
         */
    delayDuration?: number;
    /**
         * Milliseconds after a flyout closes during which moving to another trigger opens it with no
         * delay, passed to the Megamenu. Defaults to `300`.
         */
    skipDelayDuration?: number;
    /**
         * Visible text and accessible name of the drawer trigger of the mega and compact variants;
         * defaults to `"Menu"`.
         */
    drawerLabel?: string;
    /**
         * Accessible name for the navigation landmark inside the mobile drawer, keeping desktop and
         * drawer `<nav>` landmarks uniquely labelled. Defaults to `<label> mobile`.
         */
    drawerNavLabel?: string;
}
