import type { SectionHeadingLevel } from "@reddb-io/design-system/base";
import type { BlogArchivePost } from "../models/blogarchive";
/** Opt-in schema.org `ItemList` metadata for {@link BlogArchiveContract.structuredData}. */
export interface BlogArchiveStructuredData {
    /** Optional list name emitted on the `ItemList` node. */
    name?: string;
    /** Absolute origin (`https://example.com`) resolving root-relative post `href`s. */
    origin?: string;
}
/** Portable BlogArchive properties shared by native adapters. */
export interface BlogArchiveContract {
    /**
         * Posts in display order, one linked row each; the month and year label shows only on the first
         * post of each month.
         */
    posts: readonly BlogArchivePost[];
    /**
         * Replaces the month and year gutter with a two-digit issue number on every row (`01`, `02`,
         * ...); defaults to `false`.
         */
    numbered?: boolean;
    /**
         * Optional semantic heading level (`2`–`6`) for each post title inside its `<article>`.
         * Defaults to `3` so archive listings under a page `<h1>`/`<h2>` expose a real heading outline.
         */
    level?: SectionHeadingLevel;
    /** Opt in to emitting an `ItemList` JSON-LD block inline. Defaults to off. */
    structuredData?: boolean | BlogArchiveStructuredData;
}
