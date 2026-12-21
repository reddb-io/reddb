import type { ImageAsset, SectionHeadingLevel } from "@reddb-io/design-system/base";
/** Portable BlogHero properties shared by native adapters. */
export interface BlogHeroContract {
    /** Destination of the feature; the whole surface is this one link. */
    href: string;
    /**
         * Headline of the feature, rendered as a heading. The link takes its accessible name from what
         * it shows (eyebrow, title, excerpt), so speech input can name it by its visible text (WCAG
         * 2.5.3).
         */
    title: string;
    /** Short kicker above the title, such as the category; omitted, no kicker is rendered. */
    eyebrow?: string;
    /** Summary paragraph below the title; omitted, none is rendered. */
    excerpt?: string;
    /** Heading level (1 to 6) of the title; defaults to `2`. */
    level?: SectionHeadingLevel;
    /**
         * The cover as an image the app's pipeline produced, rendered through the Base Image; ignored
         * when a `media` snippet is given.
         */
    image?: ImageAsset;
    /** The `image` is the page's Largest Contentful Paint: fetched eagerly at high priority. */
    priority?: boolean;
}
