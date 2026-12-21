import type { GridListColumn, SectionHeadingLevel } from "@reddb-io/design-system/base";
/** Opt-in schema.org `ItemList` metadata for {@link BlogSummaryContract.structuredData}. */
export interface BlogSummaryStructuredData {
    /** Absolute origin (`https://example.com`) resolving root-relative post `href`s. */
    origin?: string;
}
/** Portable BlogSummary properties shared by native adapters. */
export interface BlogSummaryContract {
    /** Visible heading of the section; it also names the section region. */
    title: string;
    /** Muted supporting text under the heading; omitted, none is rendered. */
    description?: string;
    /**
         * Heading level of the section title; defaults to `2`. Each post title sits one level deeper,
         * capped at 6.
         */
    level?: SectionHeadingLevel;
    /**
         * Maximum columns of the post grid (1 to 4); defaults to `3`. The grid steps down on its own
         * width.
         */
    columns?: GridListColumn;
    /** Opt in to emitting an `ItemList` JSON-LD block inline. Defaults to off. */
    structuredData?: boolean | BlogSummaryStructuredData;
}
