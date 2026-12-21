import type { NavigationMenuEntry, NavigationMenuLink, } from "@reddb-io/design-system/base";
export type MegamenuItem = NavigationMenuEntry;
/** A labeled link column in the heavy-marketing navigation. */
export interface MegamenuGroup {
    id: string;
    label: string;
    links: readonly NavigationMenuLink[];
}
/** A configured affirmative action shared by desktop and mobile chrome. */
export interface MegamenuPrimaryAction {
    label: string;
    href: string;
    "data-track"?: string;
    "data-track-location"?: string;
    "data-track-label"?: string;
    onselect?: () => void;
}
export type MegamenuVariant = "default" | "mega";
