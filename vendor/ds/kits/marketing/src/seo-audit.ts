// Portable SEO & Semantic HTML Auditor:
// Runs identically in Node (via JSDOM in Vitest / CI gates) and in the browser
// (via DOMParser or live `document` in the Showcase `/seo` lab), so every
// Product Application can enforce the exact same semantic & SEO standard.

import { isAbsoluteUrl } from "@reddb-io/design-system/base";
import { SEO_LIMITS } from "./seo";
import { structuredDataTypes, validateStructuredData } from "./structured-data";

export type SeoAuditPillar =
  | "head"
  | "structuredData"
  | "headings"
  | "landmarks"
  | "links"
  | "media"
  | "crawlability";

export type SeoAuditSeverity = "error" | "warning";

export interface SeoAuditIssue {
  pillar: SeoAuditPillar;
  severity: SeoAuditSeverity;
  rule: string;
  message: string;
}

export interface SeoHeadingNode {
  level: number;
  text: string;
  inHeader: boolean;
  skippedFrom?: number;
}

export interface SeoLandmarkEntry {
  tag: string;
  role: string;
  label: string;
  nestedInsideMain: boolean;
}

export interface SeoSchemaSummary {
  index: number;
  types: string[];
  valid: boolean;
  issues: string[];
}

export interface SeoAuditOptions {
  /** Raw HTML string (when auditing a `Document`, pass `rawHtml` to also verify `<meta charset>` byte offset). */
  rawHtml?: string;
  /** Schema.org `@type`s required on this route. */
  expectedSchemaTypes?: readonly string[];
  /** Check `<meta charset>` within first 1024 bytes when `rawHtml` is provided. Defaults to `true`. */
  checkCharsetOffset?: boolean;
  /** Enforce FAQPage JSON-LD answers also exist in the served HTML DOM. Defaults to `true`. */
  checkFaqBodyMatch?: boolean;
  /** Enforce strict heading outline (no skipped levels like `h1 -> h3`). Defaults to `true`. */
  strictHeadingOutline?: boolean;
}

export interface SeoAuditReport {
  /** Overall 0–100 score weighted across all 7 pillars. */
  score: number;
  /** Per-pillar 0–100 scores. */
  pillarScores: Record<SeoAuditPillar, number>;
  /** All findings (errors + warnings). */
  issues: SeoAuditIssue[];
  /** Blocking errors only. */
  errors: SeoAuditIssue[];
  /** Non-blocking warnings. */
  warnings: SeoAuditIssue[];
  /** Document heading outline in DOM order. */
  outline: SeoHeadingNode[];
  /** Detected HTML5 landmarks in DOM order. */
  landmarks: SeoLandmarkEntry[];
  /** Parsed JSON-LD blocks and their validation state. */
  schemas: SeoSchemaSummary[];
  /** Key extracted metadata snapshot. */
  meta: {
    title: string;
    description: string;
    canonical: string;
    lang: string;
    robots: string;
    ogTitle: string;
    ogDescription: string;
    ogImage: string;
    twitterCard: string;
  };
}

const ANIMATED_SELECTOR = "[data-typing], [data-terminal-demo], [data-text-rotate]";
const HERO_MEDIA_SELECTOR = "[data-hero-media], [data-hero-background], [data-blog-hero-media]";
const GENERIC_LINK_TEXT = new Set([
  "click here",
  "here",
  "read more",
  "learn more",
  "more",
  "details",
  "link",
  "this link",
]);

const normalize = (text: string | null | undefined): string =>
  (text ?? "").replace(/\s+/g, " ").trim();

/**
 * Audits a parsed `Document` (browser `DOMParser` / live `document` or Node `JSDOM`)
 * against the RedDB Design System's SEO and Semantic HTML rules.
 */
export function auditDocumentSeo(
  document: Document,
  options: SeoAuditOptions = {},
): SeoAuditReport {
  const {
    rawHtml,
    expectedSchemaTypes = [],
    checkCharsetOffset = true,
    checkFaqBodyMatch = true,
    strictHeadingOutline = true,
  } = options;

  const issues: SeoAuditIssue[] = [];
  const push = (
    pillar: SeoAuditPillar,
    severity: SeoAuditSeverity,
    rule: string,
    message: string,
  ) => {
    issues.push({ pillar, severity, rule, message });
  };

  // -------------------------------------------------------------------------
  // 1. Head & Social Metadata
  const title = normalize(document.title);
  const descriptionNodes = [...document.querySelectorAll('meta[name="description"]')];
  const description = normalize(descriptionNodes[0]?.getAttribute("content"));
  const canonical = normalize(document.querySelector('link[rel="canonical"]')?.getAttribute("href"));
  const lang = normalize(document.documentElement?.getAttribute("lang"));
  const robots = normalize(document.querySelector('meta[name="robots"]')?.getAttribute("content"));
  const ogTitle = normalize(document.querySelector('meta[property="og:title"]')?.getAttribute("content"));
  const ogDescription = normalize(document.querySelector('meta[property="og:description"]')?.getAttribute("content"));
  const ogImage = normalize(document.querySelector('meta[property="og:image"]')?.getAttribute("content"));
  const twitterCard = normalize(document.querySelector('meta[name="twitter:card"]')?.getAttribute("content"));

  if (title.length < SEO_LIMITS.title.min || title.length > SEO_LIMITS.title.max) {
    push(
      "head",
      "error",
      "title-length",
      `title is ${title.length} characters (${SEO_LIMITS.title.min}–${SEO_LIMITS.title.max}): "${title}"`,
    );
  }
  if (descriptionNodes.length !== 1) {
    push("head", "error", "meta-description-count", `has ${descriptionNodes.length} meta descriptions, expected 1`);
  } else if (
    description.length < SEO_LIMITS.description.min ||
    description.length > SEO_LIMITS.description.max
  ) {
    push(
      "head",
      "error",
      "meta-description-length",
      `meta description is ${description.length} characters (${SEO_LIMITS.description.min}–${SEO_LIMITS.description.max})`,
    );
  }
  if (!isAbsoluteUrl(canonical)) {
    push("head", "error", "canonical-absolute", `canonical is missing or not absolute: "${canonical}"`);
  }
  if (!ogTitle) push("head", "error", "og-title", "og:title is missing");
  if (!ogDescription) push("head", "error", "og-description", "og:description is missing");
  if (!ogImage) push("head", "error", "og-image", "og:image is missing");
  if (!twitterCard) push("head", "warning", "twitter-card", "twitter:card is missing");
  if (!lang) push("crawlability", "error", "html-lang", "html has no lang attribute");

  if (checkCharsetOffset && rawHtml !== undefined) {
    const encoder = new TextEncoder();
    const bytes = encoder.encode(rawHtml);
    const prefix = new TextDecoder().decode(bytes.slice(0, 1024)).toLowerCase();
    if (!/<meta\s+charset\s*=/.test(prefix)) {
      push("crawlability", "error", "charset-offset", "<meta charset> is missing or not within the first 1024 bytes");
    }
  }

  // -------------------------------------------------------------------------
  // 2. Structured Data (JSON-LD) + FAQPage Body Cross-Check
  const schemas: SeoSchemaSummary[] = [];
  const declaredTypes: string[] = [];
  const faqAnswerSnippets: string[] = [];

  for (const [index, script] of [...document.querySelectorAll('script[type="application/ld+json"]')].entries()) {
    let parsed: unknown;
    try {
      parsed = JSON.parse(script.textContent ?? "");
    } catch (error) {
      const msg = `JSON-LD block ${index} does not parse: ${(error as Error).message}`;
      schemas.push({ index, types: [], valid: false, issues: [msg] });
      push("structuredData", "error", "jsonld-parse", msg);
      continue;
    }
    const types = structuredDataTypes(parsed);
    const blockIssues = validateStructuredData(parsed);
    schemas.push({ index, types, valid: blockIssues.length === 0, issues: blockIssues });
    declaredTypes.push(...types);
    for (const issue of blockIssues) {
      push("structuredData", "error", "jsonld-schema", `JSON-LD block ${index}: ${issue}`);
    }
    // Collect FAQPage answers for body cross-check
    const extractFaq = (node: unknown): void => {
      if (Array.isArray(node)) {
        node.forEach(extractFaq);
        return;
      }
      if (typeof node !== "object" || node === null) return;
      const rec = node as Record<string, unknown>;
      if (Array.isArray(rec["@graph"])) extractFaq(rec["@graph"]);
      if (rec["@type"] === "FAQPage" && Array.isArray(rec.mainEntity)) {
        for (const q of rec.mainEntity) {
          const text = normalize((q as { acceptedAnswer?: { text?: string } })?.acceptedAnswer?.text);
          if (text) faqAnswerSnippets.push(text);
        }
      }
    };
    extractFaq(parsed);
  }

  const missingTypes = expectedSchemaTypes.filter((type) => !declaredTypes.includes(type));
  if (missingTypes.length > 0) {
    push("structuredData", "error", "jsonld-expected", `JSON-LD lacks ${missingTypes.join(", ")}`);
  }
  const repeatedTypes = [...new Set(declaredTypes.filter((t, i) => declaredTypes.indexOf(t) !== i))];
  if (repeatedTypes.length > 0) {
    push(
      "structuredData",
      "error",
      "jsonld-duplicate-type",
      `JSON-LD emits ${repeatedTypes.join(", ")} more than once`,
    );
  }

  if (checkFaqBodyMatch && faqAnswerSnippets.length > 0) {
    const bodyText = normalize(document.body?.textContent).toLowerCase();
    for (const answer of faqAnswerSnippets) {
      // Match first 40 normalized chars (or full text if shorter) so minor inline formatting passes
      const probe = answer.slice(0, Math.min(48, answer.length)).toLowerCase();
      if (probe.length >= 12 && !bodyText.includes(probe)) {
        push(
          "crawlability",
          "error",
          "faq-answer-in-body",
          `FAQPage JSON-LD answer is absent from served HTML body: "${answer.slice(0, 60)}…"`,
        );
      }
    }
  }

  // -------------------------------------------------------------------------
  // 3. Heading Outline
  const headingElements = [...document.querySelectorAll("h1, h2, h3, h4, h5, h6")];
  const outline: SeoHeadingNode[] = [];
  let h1Count = 0;
  let prevLevel = 0;
  let seenH1 = false;

  for (const el of headingElements) {
    // Closed `<dialog>` elements are inert and excluded from the accessibility tree & outline.
    if (el.closest("dialog:not([open])")) continue;
    const level = Number(el.tagName.slice(1));
    const text = normalize(el.textContent);
    const inHeader = Boolean(el.closest("header[data-site-header]"));
    const node: SeoHeadingNode = { level, text, inHeader };

    if (!text) {
      push("headings", "error", "empty-heading", `<h${level}> has no text content`);
    }
    if (level === 1) {
      h1Count += 1;
      seenH1 = true;
    } else if (strictHeadingOutline && !seenH1 && inHeader) {
      push("headings", "error", "heading-in-site-header", `<h${level}> "${text}" appears inside site header before <h1>`);
    }
    if (strictHeadingOutline && prevLevel > 0 && level > prevLevel + 1) {
      node.skippedFrom = prevLevel;
      push(
        "headings",
        "error",
        "heading-skip",
        `heading skips from <h${prevLevel}> to <h${level}>: "${text}"`,
      );
    }
    prevLevel = level;
    outline.push(node);
  }

  if (h1Count !== 1) {
    push("headings", "error", "h1-count", `has ${h1Count} h1 elements, expected exactly 1`);
  }

  // -------------------------------------------------------------------------
  // 4. Landmarks & Duplicate IDs
  const landmarks: SeoLandmarkEntry[] = [];
  const mainElements = [...document.querySelectorAll("main")];
  if (mainElements.length !== 1) {
    push("landmarks", "error", "main-count", `has ${mainElements.length} <main> landmarks, expected exactly 1`);
  }

  const navNames = new Map<string, number>();
  for (const el of document.querySelectorAll("header, nav, main, aside, footer")) {
    const tag = el.tagName.toLowerCase();
    const nestedInsideMain = tag !== "main" && Boolean(el.closest("main"));
    const ariaLabel = normalize(el.getAttribute("aria-label"));
    const labelledBy = normalize(el.getAttribute("aria-labelledby"));
    const labelText = ariaLabel || (labelledBy ? normalize(document.getElementById(labelledBy)?.textContent) : "");
    const role =
      tag === "header" ? (nestedInsideMain ? "section-header" : "banner") :
      tag === "footer" ? (nestedInsideMain ? "section-footer" : "contentinfo") :
      tag === "nav" ? "navigation" :
      tag === "aside" ? "complementary" : "main";

    landmarks.push({ tag, role, label: labelText, nestedInsideMain });

    if (tag === "header" && el.hasAttribute("data-site-header") && nestedInsideMain) {
      push("landmarks", "error", "site-header-in-main", "<SiteHeader> (<header>) is nested inside <main>; move it outside so it keeps the banner landmark role");
    }
    if (tag === "footer" && el.hasAttribute("data-footer") && nestedInsideMain) {
      push("landmarks", "error", "site-footer-in-main", "<Footer> (<footer>) is nested inside <main>; move it outside so it keeps the contentinfo landmark role");
    }
    if (tag === "nav") {
      if (!labelText) {
        push("landmarks", "warning", "nav-label", "<nav> landmark has no aria-label or aria-labelledby");
      } else {
        const key = labelText.toLowerCase();
        navNames.set(key, (navNames.get(key) ?? 0) + 1);
      }
    }
  }

  for (const [name, count] of navNames) {
    if (count > 1) {
      push("landmarks", "error", "duplicate-nav-label", `${count} <nav> landmarks share the same accessible name "${name}"`);
    }
  }

  const idCounts = new Map<string, number>();
  for (const el of document.querySelectorAll("[id]")) {
    const id = el.getAttribute("id");
    if (!id) continue;
    idCounts.set(id, (idCounts.get(id) ?? 0) + 1);
  }
  for (const [id, count] of idCounts) {
    if (count > 1) {
      push("landmarks", "error", "duplicate-id", `duplicate id="${id}" appears ${count} times`);
    }
  }

  // -------------------------------------------------------------------------
  // 5. Links & Crawlability
  const anchors = [...document.querySelectorAll("a")];
  let hashCount = 0;
  for (const anchor of anchors) {
    const href = anchor.getAttribute("href");
    if (href === "#") hashCount += 1;
    if (anchor.getAttribute("target") === "_blank") {
      const relTokens = normalize(anchor.getAttribute("rel")).toLowerCase().split(" ");
      if (!relTokens.includes("noopener")) {
        push("links", "error", "unsafe-target-blank", `anchor href="${href ?? ""}" uses target="_blank" without rel="noopener"`);
      }
    }
    const accessibleName = normalize(anchor.getAttribute("aria-label")) || normalize(anchor.textContent);
    if (href && GENERIC_LINK_TEXT.has(accessibleName.toLowerCase())) {
      push("links", "warning", "generic-anchor-text", `anchor href="${href}" uses generic text "${accessibleName}"`);
    }
  }
  if (hashCount > 0) {
    push("links", "error", "hash-href", `has ${hashCount} href="#" links`);
  }

  // Animated text crawlability
  for (const root of document.querySelectorAll<HTMLElement>(ANIMATED_SELECTOR)) {
    const labelled = [root, ...root.querySelectorAll<HTMLElement>("[aria-label]")].filter((el) =>
      el.hasAttribute("aria-label"),
    );
    for (const element of labelled) {
      const label = normalize(element.getAttribute("aria-label"));
      if (label && !normalize(element.textContent).includes(label)) {
        push("crawlability", "error", "animated-text-hidden", `animated text exists only in aria-label: "${label.slice(0, 48)}"`);
      }
    }
  }

  // -------------------------------------------------------------------------
  // 6. Media & Core Web Vitals (CLS / LCP)
  const images = [...document.querySelectorAll("img")];
  const imgLabel = (img: Element) => (img.getAttribute("src") ?? "(no src)").slice(0, 80);
  for (const img of images) {
    if (!img.hasAttribute("alt")) {
      push("media", "error", "img-alt", `img ${imgLabel(img)} has no alt`);
    }
    const sized = Number(img.getAttribute("width")) > 0 && Number(img.getAttribute("height")) > 0;
    const ratio = /aspect-ratio\s*:/.test(img.getAttribute("style") ?? "");
    if (!sized && !ratio) {
      push("media", "error", "img-box", `img ${imgLabel(img)} reserves no box (width/height or aspect-ratio)`);
    }
  }
  const prioritised = images.filter((img) => img.getAttribute("fetchpriority") === "high");
  if (prioritised.length > 1) {
    push("media", "error", "multiple-lcp-priority", `${prioritised.length} images claim fetchpriority="high"; only the LCP image may`);
  }
  for (const img of prioritised) {
    if (img.getAttribute("loading") === "lazy") {
      push("media", "error", "priority-lazy", `priority img ${imgLabel(img)} is lazy`);
    }
  }
  const heroImg = images.find((img) => img.closest(HERO_MEDIA_SELECTOR));
  if (heroImg && heroImg.getAttribute("fetchpriority") !== "high") {
    push("media", "error", "hero-priority", `hero img ${imgLabel(heroImg)} is not fetchpriority="high"`);
  }
  for (const img of images) {
    if (img.getAttribute("fetchpriority") === "high") continue;
    if ((img.getAttribute("src") ?? "").startsWith("data:")) continue;
    if (img.getAttribute("loading") !== "lazy") {
      push("media", "error", "non-lcp-eager", `img ${imgLabel(img)} is neither the priority image nor lazy`);
    }
  }

  // -------------------------------------------------------------------------
  // 7. Scoring
  const pillars: SeoAuditPillar[] = [
    "head",
    "structuredData",
    "headings",
    "landmarks",
    "links",
    "media",
    "crawlability",
  ];
  const pillarScores = {} as Record<SeoAuditPillar, number>;
  for (const pillar of pillars) {
    const pillarIssues = issues.filter((i) => i.pillar === pillar);
    const penalty = pillarIssues.reduce((sum, i) => sum + (i.severity === "error" ? 25 : 8), 0);
    pillarScores[pillar] = Math.max(0, 100 - penalty);
  }
  const score = Math.round(
    pillars.reduce((sum, p) => sum + pillarScores[p], 0) / pillars.length,
  );

  return {
    score,
    pillarScores,
    issues,
    errors: issues.filter((i) => i.severity === "error"),
    warnings: issues.filter((i) => i.severity === "warning"),
    outline,
    landmarks,
    schemas,
    meta: {
      title,
      description,
      canonical,
      lang,
      robots,
      ogTitle,
      ogDescription,
      ogImage,
      twitterCard,
    },
  };
}
