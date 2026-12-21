// The SEO head's rules, as code.
//
// `SeoHead` warns against these limits in development, and the showcase's
// static SEO lint fails a prerendered page against the same numbers, so a
// Product Application can run the DS's rules on its own build output instead
// of copying the thresholds.

import { isAbsoluteUrl } from "@reddb-io/design-system/base";

/** Character limits a search result shows without truncating. */
export const SEO_LIMITS = {
  title: { min: 10, max: 60 },
  description: { min: 50, max: 160 },
} as const;

/** Structured options for building a standards-compliant `robots` meta directive. */
export interface SeoRobotsOptions {
  /** Allow indexing the page (`index` vs `noindex`). Defaults to `true`. */
  index?: boolean;
  /** Allow following links on the page (`follow` vs `nofollow`). Defaults to `true`. */
  follow?: boolean;
  /** Maximum text snippet length (`-1` for unlimited, `0` to disable). */
  maxSnippet?: number;
  /** Maximum image preview size for Google Search & Discover. */
  maxImagePreview?: "none" | "standard" | "large";
  /** Maximum video preview seconds (`-1` for unlimited, `0` to disable). */
  maxVideoPreview?: number;
  /** Prevent serving cached/archived snapshots (`noarchive`). */
  noarchive?: boolean;
  /** Prevent translation offers (`notranslate`). */
  notranslate?: boolean;
  /** Prevent indexing images on the page (`noimageindex`). */
  noimageindex?: boolean;
}

/** Recommended directive for public pages targeting Google Search, Discover and AI Overviews. */
export const SEO_ROBOTS_INDEX =
  "index, follow, max-image-preview:large, max-snippet:-1, max-video-preview:-1" as const;

/** Recommended directive for utility, search, preview or error routes. */
export const SEO_ROBOTS_NOINDEX = "noindex, follow" as const;

/** Builds a clean `robots` meta directive string from typed options. */
export function formatRobots(options: SeoRobotsOptions): string {
  const tokens: string[] = [
    options.index === false ? "noindex" : "index",
    options.follow === false ? "nofollow" : "follow",
  ];
  if (options.maxImagePreview) tokens.push(`max-image-preview:${options.maxImagePreview}`);
  if (options.maxSnippet !== undefined) tokens.push(`max-snippet:${options.maxSnippet}`);
  if (options.maxVideoPreview !== undefined) tokens.push(`max-video-preview:${options.maxVideoPreview}`);
  if (options.noarchive) tokens.push("noarchive");
  if (options.notranslate) tokens.push("notranslate");
  if (options.noimageindex) tokens.push("noimageindex");
  return tokens.join(", ");
}

/** Converts a BCP 47 `hreflang` tag (e.g. `pt-BR`) to an Open Graph locale (`pt_BR`), or `undefined` if non-regional (`en`, `x-default`). */
export function hreflangToOgLocale(hreflang: string): string | undefined {
  const match = /^([a-z]{2,3})-([a-z]{2})$/i.exec(hreflang.trim());
  if (!match) return undefined;
  return `${match[1]!.toLowerCase()}_${match[2]!.toUpperCase()}`;
}

/** What {@link validateSeo} reads: the final title (after the template), description, canonical. */
export interface SeoFields {
  title: string;
  description: string;
  canonical: string;
}

/** One broken SEO rule: which field, and a sentence saying what is wrong. */
export interface SeoIssue {
  field: keyof SeoFields;
  message: string;
}

/** Apply a site-name template (`%s — RedDB`) to a page title; no template returns the title. */
export function formatSeoTitle(title: string, template?: string): string {
  return template === undefined ? title : template.replace("%s", title);
}

/** Every SEO rule `fields` breaks; an empty list means the head passes. */
export function validateSeo(fields: SeoFields): SeoIssue[] {
  const issues: SeoIssue[] = [];
  const title = fields.title.trim();
  const description = fields.description.trim();
  const { title: titleLimit, description: descriptionLimit } = SEO_LIMITS;

  if (title.length < titleLimit.min || title.length > titleLimit.max) {
    issues.push({
      field: "title",
      message: `title is ${title.length} characters; keep it within ${titleLimit.min}–${titleLimit.max}: "${title}"`,
    });
  }
  if (description.length < descriptionLimit.min || description.length > descriptionLimit.max) {
    issues.push({
      field: "description",
      message: `description is ${description.length} characters; keep it within ${descriptionLimit.min}–${descriptionLimit.max}`,
    });
  }
  if (!isAbsoluteUrl(fields.canonical)) {
    issues.push({
      field: "canonical",
      message: `canonical must be an absolute http(s) URL, got "${fields.canonical}"`,
    });
  }
  return issues;
}

const warned = new Set<string>();

/**
 * Warn once per message, and only in development (the consumer's bundler sets
 * `import.meta.env.DEV`), about each SEO rule a component's input breaks.
 * Production stays silent: the static lint is where a broken head fails.
 */
export function warnSeo(component: string, messages: readonly string[]): void {
  if (!(import.meta as ImportMeta & { env?: { DEV?: boolean } }).env?.DEV) return;
  for (const message of messages) {
    const key = `${component}\u0000${message}`;
    if (warned.has(key)) continue;
    warned.add(key);
    console.warn(`[reddb ${component}] ${message}`);
  }
}
