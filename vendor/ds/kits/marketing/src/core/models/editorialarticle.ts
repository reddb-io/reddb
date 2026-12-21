import type { JsonLdNode } from "@reddb-io/design-system/base";
import type { StructuredImage } from "../../structured-data";
export interface EditorialArticleTag {
    id: string;
    label: string;
    href: string;
}
/** What the article's JSON-LD needs beyond the props it already renders. */
export interface EditorialArticleStructuredData {
    /** Absolute canonical URL of the article. */
    url: string;
    /** schema.org type; defaults to `BlogPosting` (a journal entry). */
    type?: "BlogPosting" | "Article" | "TechArticle";
    /** Representative image(s), by absolute URL. */
    image?: string | StructuredImage;
    /** ISO 8601 date of the last substantive change; defaults to `publishedAt`. */
    modifiedAt?: string;
    /** The publisher node (see `organization()`), or its `@id`. */
    publisher?: JsonLdNode | string;
    /** BCP 47 language tag of the article. */
    inLanguage?: string;
    /** Approximate word count for editorial search & AI summaries. */
    wordCount?: number;
    /** Reading duration in ISO 8601 format (for example `PT9M`). */
    timeRequired?: string;
    /** CSS selectors naming the speakable summary passages (Google Speakable / AI Overviews). */
    speakable?: readonly string[];
    /** Primary topics the article covers. */
    about?: readonly string[];
    /** Reader proficiency level when `type` is `"TechArticle"`. */
    proficiencyLevel?: string;
    /** Runtime or platform prerequisites when `type` is `"TechArticle"`. */
    dependencies?: string;
}
