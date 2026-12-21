/** Opt-in schema.org `Review` metadata for {@link TestimonialContract.structuredData}. */
export interface TestimonialStructuredData {
    /** Name (or `{ name, type?, url? }`) of the product, engine or service being reviewed. */
    itemReviewed: string | { name: string; type?: string; url?: string };
    /** Optional numeric rating score (e.g. `5`). */
    ratingValue?: number;
    /** Optional maximum rating scale (defaults to `5`). */
    bestRating?: number;
    /** Optional ISO 8601 publication date of the review. */
    datePublished?: string;
}
/** Portable Testimonial properties shared by native adapters. */
export interface TestimonialContract {
    /** Caller-owned words, preserved as a native quotation. */
    quote: string;
    /** Visible and accessible name of the person being quoted. */
    author: string;
    /** Optional caller-owned role or organization context. */
    role?: string;
    /** Optional canonical URL of the quoted case study, interview or post, emitted on `<blockquote cite>`. */
    cite?: string;
    /**
         * Image URL of the person's avatar; when omitted, or when the image fails to load,
         * `avatarFallback` shows instead.
         */
    avatarSrc?: string;
    /** Required visible fallback delegated to the canonical Avatar. */
    avatarFallback: string;
    /** Opt in to emitting a schema.org `Review` JSON-LD block inline. Defaults to off. */
    structuredData?: TestimonialStructuredData;
}
