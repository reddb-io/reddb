import type { SectionHeadingLevel } from "@reddb-io/design-system/base";
import type { FooterItem, FooterColumn, FooterVariant } from "../models/footer";
/** Portable Footer properties shared by native adapters. */
export interface FooterContract {
    /** Footer destinations, kept in canonical NavigationMenu data. */
    items?: readonly FooterItem[];
    /** Heavy-marketing destination columns. Used only by the mega variant. */
    columns?: readonly FooterColumn[];
    /** Expand-only heavy-marketing arrangement. */
    variant?: FooterVariant;
    /** Accessible name that distinguishes this navigation from the header. */
    label?: string;
    /**
         * Optional heading level for mega footer column labels (`2`–`6`). Omitted by default so
         * footer columns render `<p>` labels instead of polluting the main document heading outline.
         */
    headingLevel?: SectionHeadingLevel;
    /** Open navigation section, bindable through the canonical contract. */
    value?: string;
}
