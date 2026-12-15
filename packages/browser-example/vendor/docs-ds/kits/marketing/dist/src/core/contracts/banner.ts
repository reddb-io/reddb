import type { SectionHeadingLevel } from "@reddb-io/design-system/base";

/** Portable Banner properties shared by native adapters. */
export interface BannerContract {
    /** Visible text that names the announcement region. */
    title: string;
    /**
         * Outline depth of `title` (`2`–`6`), or `"none"` to render a `<p>` when the banner sits
         * above the page's `<h1>` (for example in site chrome). Defaults to `2`.
         */
    level?: SectionHeadingLevel | "none";
    /** Whether the canonical keyboard dismissal control is rendered. */
    dismissible?: boolean;
    /** Accessible name for the dismissal control. */
    dismissLabel?: string;
}
