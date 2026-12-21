import type { NavigationMenuEntry, NavigationMenuLink, } from "@reddb-io/design-system/base";
export type FooterItem = NavigationMenuEntry;
/** A labeled destination column in the heavy-marketing footer. */
export interface FooterColumn {
    id: string;
    label: string;
    links: readonly NavigationMenuLink[];
}
export type FooterVariant = "default" | "mega";
