/** Portable CategoryChip properties shared by native adapters. */
export interface CategoryChipContract {
    /**
         * Category name shown in the chip; it also leads the default accessible name, which reads
         * "<label>, <count> articles".
         */
    label: string;
    /** Destination page for the category; filtering and routing stay with the page. */
    href: string;
    /**
         * Number of articles in the category: shown as a trailing figure hidden from assistive tech,
         * and spoken in the default accessible name.
         */
    count: number;
    /**
         * Marks the current category: sets `aria-current="page"` and the selected treatment; defaults
         * to `false`.
         */
    active?: boolean;
}
