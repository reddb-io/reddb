export interface BlogArchivePost {
    /** Stable consumer-owned identity. */
    id: string;
    title: string;
    href: string;
    excerpt?: string;
    category: string;
    /** Machine-readable publication date. */
    publishedAt: string;
    /** Caller-formatted day label. */
    publishedLabel: string;
    /** Caller-formatted month, normally three letters. */
    monthLabel: string;
    /** Caller-formatted year. */
    yearLabel: string;
    readingLabel?: string;
}
