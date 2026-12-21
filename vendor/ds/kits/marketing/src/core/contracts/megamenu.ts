import type { NavigationMenuOrientation, NavigationMenuSize, SectionHeadingLevel } from "@reddb-io/design-system/base";
import type { MegamenuItem, MegamenuGroup, MegamenuPrimaryAction, MegamenuVariant } from "../models/megamenu";
/** Portable Megamenu properties shared by native adapters. */
export interface MegamenuContract {
    /** Accessible name for this site navigation. */
    label?: string;
    /** Destinations and caller-owned flyout groups. */
    items?: readonly MegamenuItem[];
    /** Heavy-marketing link columns. Used only by the mega variant. */
    groups?: readonly MegamenuGroup[];
    /** Heavy-marketing affirmative action, including analytics attributes. */
    primaryAction?: MegamenuPrimaryAction;
    /** Expand-only heavy-marketing arrangement. */
    variant?: MegamenuVariant;
    /**
         * Optional heading level for mega group labels (`2`–`6`). Omitted by default so a
         * header Megamenu renders `<p>` labels instead of emitting headings above the page `<h1>`.
         */
    headingLevel?: SectionHeadingLevel;
    /**
         * `horizontal` is a header row with flyouts; `vertical` stacks every
         * destination and section to fit a narrow panel, such as a drawer.
         */
    orientation?: NavigationMenuOrientation;
    /** Open section, bindable through the canonical NavigationMenu. */
    value?: string;
    /** Canonical control size. */
    size?: NavigationMenuSize;
    /**
         * Milliseconds the pointer rests on a trigger before its flyout opens; used by the default
         * variant only. Defaults to `200`.
         */
    delayDuration?: number;
    /**
         * Milliseconds after a flyout closes during which moving to another trigger opens it with no
         * delay; used by the default variant only. Defaults to `300`.
         */
    skipDelayDuration?: number;
}
