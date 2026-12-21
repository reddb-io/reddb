/** The Open Graph image: an absolute URL with its intrinsic size and a text alternative. */
export interface SeoImage {
    /** Absolute image URL; 1200×630 suits every major preview. */
    url: string;
    /** Intrinsic width in pixels. */
    width: number;
    /** Intrinsic height in pixels. */
    height: number;
    /** What the image shows, for readers who cannot see it. */
    alt: string;
    /** MIME type, such as `image/png`. */
    type?: string;
}
/** One language or regional alternate of the page. */
export interface SeoAlternate {
    /** BCP 47 language tag, or `x-default`. */
    hreflang: string;
    /** Absolute URL of that alternate. */
    href: string;
}
/** A syndication feed or machine-readable discovery alternate (RSS, Atom, JSON Feed, `llms.txt`). */
export interface SeoFeed {
    /** MIME type, such as `application/rss+xml`, `application/atom+xml` or `text/plain`. */
    type: string;
    /** Human-readable feed title, shown by feed readers and discovery tools. */
    title: string;
    /** Absolute URL of the feed or discovery document. */
    href: string;
}
/** Article metadata for `type="article"`. */
export interface SeoArticle {
    /** ISO 8601 publication time. */
    publishedTime?: string;
    /** ISO 8601 time of the last change. */
    modifiedTime?: string;
    /** Author names or profile URLs. */
    authors?: readonly string[];
    /** The article's section. */
    section?: string;
    /** Tags, one `article:tag` each. */
    tags?: readonly string[];
}
/** Twitter/X card options; the title, description and image come from Open Graph. */
export interface SeoTwitter {
    /** Card layout; defaults to `summary_large_image` with an image, `summary` without. */
    card?: "summary" | "summary_large_image";
    /** The site's handle, such as `@reddb_io`. */
    site?: string;
    /** The author's handle. */
    creator?: string;
}
/** Open Graph object types a public page uses. */
export type SeoType = "website" | "article" | "product" | "profile";
