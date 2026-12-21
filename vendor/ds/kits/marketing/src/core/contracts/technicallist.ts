import type { TechnicalListItem, TechnicalListInk } from "../models/technicallist";
/** Portable TechnicalList properties shared by native adapters. */
export interface TechnicalListContract {
    /**
         * Entries in order: each has an `id`, a `title`, and optional `meta`, `code` and `description`
         * shown beside or beneath it.
         */
    items: readonly TechnicalListItem[];
    /**
         * Accessible name for the list; leave it out when surrounding content already names the list.
         */
    label?: string;
    /** Page ink (default), or inverted ink for a list set on a dark band. */
    ink?: TechnicalListInk;
}
