import type { JsonLdDocument, JsonLdNode } from "@reddb-io/design-system/base";
import type { SeoImage, SeoAlternate, SeoArticle, SeoFeed, SeoTwitter, SeoType } from "../models/seohead";
/** Portable SeoHead properties shared by native adapters. */
export interface SeoHeadContract {
    /** The page's own title, without the site name; it is also the `og:title`. */
    title: string;
    /**
         * Template for the document `<title>`, with `%s` where the page title goes, such as
         * `%s — RedDB`. Omitted, the title is used as written (a home page usually omits it).
         */
    titleTemplate?: string;
    /** Meta and Open Graph description: 50–160 characters of plain text. */
    description: string;
    /** Absolute canonical URL of the page; also the `og:url`. */
    canonical: string;
    /** `robots` directives, such as `noindex, follow` or `SEO_ROBOTS_INDEX`; omitted, none is emitted. */
    robots?: string;
    /** Optional author name emitted as `<meta name="author">`. */
    author?: string;
    /** Optional browser chrome tint emitted as `<meta name="theme-color">`. */
    themeColor?: string;
    /** Open Graph object type; defaults to `website`. */
    type?: SeoType;
    /** The site's name, emitted as `og:site_name`. */
    siteName?: string;
    /** The Open Graph and Twitter preview image; omitted, no image is emitted. */
    image?: SeoImage;
    /** Open Graph locale, such as `en_US` (the default) or `pt_BR`. */
    locale?: string;
    /** Language and regional alternates, emitted as `<link rel="alternate" hreflang>` and `og:locale:alternate`. */
    alternates?: readonly SeoAlternate[];
    /** Absolute URL of the previous page in a paginated series (`<link rel="prev">`). */
    prev?: string;
    /** Absolute URL of the next page in a paginated series (`<link rel="next">`). */
    next?: string;
    /** Syndication feeds and discovery links (RSS, Atom, `llms.txt`), emitted as `<link rel="alternate" type=...>`. */
    feeds?: readonly SeoFeed[];
    /** Twitter/X card options. */
    twitter?: SeoTwitter;
    /** Article times, authors, section and tags, emitted when `type` is `article`. */
    article?: SeoArticle;
    /**
         * JSON-LD for the page, in the head: one document or a list of nodes emitted as one `@graph`.
         * A component describing the same entity must leave its own `structuredData` off.
         */
    jsonLd?: JsonLdDocument | readonly JsonLdNode[];
}
