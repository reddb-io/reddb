import type { SectionHeadingLevel } from "@reddb-io/design-system/base";
import type { BlogArchivePost } from "../models/blogarchive";
import type { EditorialArticleTag, EditorialArticleStructuredData } from "../models/editorialarticle";
/** Portable EditorialArticle properties shared by native adapters. */
export interface EditorialArticleContract {
    /** Article headline, rendered as `h1` by default (configurable via `level`). */
    title: string;
    /** Outline depth of the article headline (`1`–`6`). Defaults to `1`. */
    level?: SectionHeadingLevel;
    /** Standfirst under the headline, in muted body ink. */
    description: string;
    /** Category name, shown first in the metadata line. */
    category: string;
    /** When set, the category in the metadata line links here; omitted, it is plain text. */
    categoryHref?: string;
    /** Machine-readable publication date, set as the `datetime` of the metadata `<time>`. */
    publishedAt: string;
    /** Caller-formatted visible publication date, shown in the metadata line. */
    publishedLabel: string;
    /** Optional machine-readable last-modified ISO 8601 date, emitted as a visible `<time>` when paired with `modifiedLabel`. */
    modifiedAt?: string;
    /** Caller-formatted visible last-modified date, shown alongside `publishedLabel` for freshness clarity. */
    modifiedLabel?: string;
    /** Author name, shown inside semantic `<address>` as `By <author>` in the metadata line. */
    author: string;
    /** Optional author profile URL; when set, renders `<a rel="author">` inside `<address>`. */
    authorHref?: string;
    /** Caller-formatted reading time, shown last in the metadata line. */
    readingLabel: string;
    /**
         * Tags rendered as hash-prefixed `rel="tag"` links in an `Article tags` navigation; defaults to
         * none, which hides the navigation.
         */
    tags?: readonly EditorialArticleTag[];
    /**
         * Posts for the closing related-reading section, listed as a numbered `BlogArchive`; defaults to
         * none, which hides the section.
         */
    related?: readonly BlogArchivePost[];
    /** Optional eyebrow kicker above the related-reading heading; defaults to `"Keep reading"`. */
    relatedKicker?: string;
    /** Optional heading for the related-reading section; defaults to `"More from the engine."`. */
    relatedHeading?: string;
    /**
         * Opt in to emitting the article as `BlogPosting` (or `Article`) JSON-LD, built
         * from the headline, standfirst, dates, author, category and tags it already renders plus the
         * canonical `url` given here. Defaults to off, so a page whose head already describes the
         * article never emits it twice.
         */
    structuredData?: EditorialArticleStructuredData;
}
