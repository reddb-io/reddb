import type { SectionHeadingLevel } from "@reddb-io/design-system/base";
/** Portable BlogCarousel properties shared by native adapters. */
export interface BlogCarouselContract {
    /** Accessible name for the carousel region, set as the `aria-label` of its section. */
    label: string;
    /** Heading level (1 to 6) of every article title in the rail; defaults to `3`. */
    level?: SectionHeadingLevel;
    /**
         * Extra classes, merged onto each article's `<li>`, the slot that sets its width in the rail.
         */
    itemClass?: string;
}
