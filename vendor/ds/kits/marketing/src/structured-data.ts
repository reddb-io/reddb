// Structured Data builders: pure functions from the shapes the
// Marketing components already take to schema.org JSON-LD nodes, plus the
// validator the static SEO lint runs. Nothing here renders; `JsonLd` and
// `SeoHead` serialize what these return through Base's `serializeJsonLd`.
//
// The Brand is untouched: `organization()` takes the logo as an image URL the
// Product Application passes, so no Mark is altered, re-encoded or inlined.

import {
  SCHEMA_ORG,
  absoluteUrl,
  isAbsoluteUrl,
  type JsonLdDocument,
  type JsonLdNode,
} from "@reddb-io/design-system/base";

/** An image by absolute URL, with optional intrinsic size and a text alternative. */
export interface StructuredImage {
  url: string;
  width?: number;
  height?: number;
  alt?: string;
}

/** A person or organization named by text, or with a profile URL. */
export type StructuredAgent = string | { name: string; url?: string; type?: "Person" | "Organization" };

/** Input for {@link organization}: the publisher behind a site. */
export interface OrganizationInput {
  name: string;
  /** Absolute home page URL. */
  url: string;
  /** Logo image URL (a Brand asset the app serves); it is referenced, never altered. */
  logo?: string | StructuredImage;
  description?: string;
  /** Profiles that identify the same organization (GitHub, LinkedIn, …). */
  sameAs?: readonly string[];
  /** Stable node id; defaults to `<url>#organization`. */
  id?: string;
}

/** Input for {@link website}. */
export interface WebsiteInput {
  name: string;
  url: string;
  description?: string;
  /** BCP 47 language tag, such as `en`. */
  inLanguage?: string;
  /** The publisher node, or its `@id`. */
  publisher?: JsonLdNode | string;
  /** Site search URL with `{search_term_string}` where the query goes. */
  searchUrlTemplate?: string;
  /** Stable node id; defaults to `<url>#website`. */
  id?: string;
}

/** Input for {@link article} and {@link blogPosting}: EditorialArticle-shaped data plus its URL. */
export interface ArticleInput {
  /** The headline (EditorialArticle `title`). */
  title: string;
  /** The standfirst (EditorialArticle `description`). */
  description: string;
  /** Absolute canonical URL of the article. */
  url: string;
  /** ISO 8601 publication date (EditorialArticle `publishedAt`). */
  publishedAt: string;
  /** ISO 8601 date of the last substantive change; defaults to `publishedAt`. */
  modifiedAt?: string;
  author: StructuredAgent | readonly StructuredAgent[];
  image?: string | StructuredImage | readonly (string | StructuredImage)[];
  /** The article's section (EditorialArticle `category`). */
  category?: string;
  /** Keywords (EditorialArticle `tags`, by label). */
  tags?: readonly (string | { label: string })[];
  /** The publisher node, or its `@id`. */
  publisher?: JsonLdNode | string;
  inLanguage?: string;
  /** Approximate word count for long-form editorial articles and AI summaries. */
  wordCount?: number;
  /** Reading duration in ISO 8601 format (for example `PT9M`). */
  timeRequired?: string;
  /** CSS selectors naming the speakable headline/summary passages (Google Speakable / AI Overviews). */
  speakable?: readonly string[];
  /** Topics the article is primarily about. */
  about?: readonly string[];
}

/** Input for {@link techArticle}: technical documentation or architecture guide. */
export interface TechArticleInput extends ArticleInput {
  /** Target reader proficiency (for example `Beginner`, `Intermediate`, `Expert`). */
  proficiencyLevel?: string;
  /** Runtime or platform prerequisites (for example `Rust 1.85+, Node 22+`). */
  dependencies?: string;
}

/** Input for {@link webPage}, {@link collectionPage}, {@link profilePage}, or {@link contactPage}. */
export interface WebPageInput {
  name: string;
  url: string;
  description?: string;
  inLanguage?: string;
  /** Parent WebSite node or its `@id`. */
  isPartOf?: JsonLdNode | string;
  /** BreadcrumbList node or its `@id`. */
  breadcrumb?: JsonLdNode | string;
  /** Main entity described by the page (e.g. a `Person`, `ItemList`, or `Organization`). */
  mainEntity?: JsonLdNode | string;
  /** CSS selectors naming the speakable summary passages. */
  speakable?: readonly string[];
  datePublished?: string;
  dateModified?: string;
  id?: string;
}

/** One entry in an {@link itemList}. */
export interface ItemListEntry {
  name: string;
  url?: string;
  description?: string;
  /** Optional typed schema node (`Person`, `Article`, `Product`, …) embedded as `item`. */
  item?: JsonLdNode;
}

/** Input for {@link person}. */
export interface PersonInput {
  name: string;
  jobTitle?: string;
  description?: string;
  url?: string;
  image?: string | StructuredImage;
  sameAs?: readonly string[];
  worksFor?: JsonLdNode | string;
  id?: string;
}

/** Input for {@link aggregateRating}. */
export interface AggregateRatingInput {
  ratingValue: number;
  reviewCount?: number;
  ratingCount?: number;
  bestRating?: number;
  worstRating?: number;
}

/** Input for {@link review}. */
export interface ReviewInput {
  author: StructuredAgent;
  reviewBody: string;
  /** The product, service or organization being reviewed. */
  itemReviewed: string | { name: string; type?: string; url?: string };
  ratingValue?: number;
  bestRating?: number;
  worstRating?: number;
  datePublished?: string;
  url?: string;
}

/** One step inside a {@link howTo} guide. */
export interface HowToStepInput {
  name: string;
  text: string;
  url?: string;
  image?: string | StructuredImage;
}

/** Input for {@link howTo}. */
export interface HowToInput {
  name: string;
  description?: string;
  /** ISO 8601 duration (for example `PT5M`). */
  totalTime?: string;
  image?: string | StructuredImage;
  steps: readonly HowToStepInput[];
}

/** Input for {@link videoObject}. */
export interface VideoObjectInput {
  name: string;
  description: string;
  thumbnailUrl: string | readonly string[];
  /** ISO 8601 upload date. */
  uploadDate: string;
  contentUrl?: string;
  embedUrl?: string;
  /** ISO 8601 duration (for example `PT1M30S`). */
  duration?: string;
}

/** One FAQ entry as plain text (a Faq item's `question` and `answerText`). */
export interface FaqPageItem {
  question: string;
  /** The answer as plain text; an item without one is left out. */
  answerText?: string;
}

/** Input for {@link offer}. */
export interface OfferInput {
  /** Machine-readable price, such as `0` or `29`. */
  price: number | string;
  /** ISO 4217 currency code, such as `USD`. */
  currency: string;
  name?: string;
  url?: string;
  availability?: "InStock" | "PreOrder" | "OutOfStock" | "LimitedAvailability" | "OnlineOnly";
  /** Billing period text for a recurring price (`month`, `year`). */
  billingPeriod?: string;
}

/** Input for {@link product}. */
export interface ProductInput {
  name: string;
  description?: string;
  url?: string;
  image?: string | StructuredImage;
  brand?: string;
  offers: JsonLdNode | readonly JsonLdNode[];
}

/** A Pricing plan reduced to what an Offer needs. */
export interface PlanOfferInput {
  name: string;
  /** Machine-readable price; a plan without one is left out. */
  amount?: number;
  action?: { href: string };
}

/** Input for {@link softwareApplication}. */
export interface SoftwareApplicationInput {
  name: string;
  description: string;
  url: string;
  /** schema.org application category; defaults to `DeveloperApplication`. */
  applicationCategory?: string;
  /** Platforms it runs on, such as `Linux, macOS, Windows`. */
  operatingSystem: string;
  offers?: JsonLdNode | readonly JsonLdNode[];
  image?: string | StructuredImage;
  softwareVersion?: string;
  /** Licence document URL. */
  license?: string;
  publisher?: JsonLdNode | string;
}

function imageObject(image: string | StructuredImage): JsonLdNode {
  if (typeof image === "string") return { "@type": "ImageObject", url: image };
  return compact({
    "@type": "ImageObject",
    url: image.url,
    width: image.width,
    height: image.height,
    caption: image.alt,
  });
}

function agent(value: StructuredAgent): JsonLdNode {
  if (typeof value === "string") return { "@type": "Person", name: value };
  return compact({ "@type": value.type ?? "Person", name: value.name, url: value.url });
}

function reference(value: JsonLdNode | string | undefined): JsonLdNode | { "@id": string } | undefined {
  if (value === undefined) return undefined;
  if (typeof value === "string") return { "@id": value };
  const { "@context": _context, ...node } = value;
  return node as JsonLdNode;
}

function many<T>(value: T | readonly T[]): readonly T[] {
  return Array.isArray(value) ? (value as readonly T[]) : [value as T];
}

/** Drop `undefined` properties so a node carries only what the caller supplied. */
function compact<T extends Record<string, unknown>>(node: T): T {
  return Object.fromEntries(Object.entries(node).filter(([, value]) => value !== undefined)) as T;
}

function withContext(node: JsonLdNode): JsonLdNode {
  return { "@context": SCHEMA_ORG, ...node };
}

/** A schema.org `Organization`: the publisher a site and its articles point to. */
export function organization(input: OrganizationInput): JsonLdNode {
  return withContext(compact({
    "@type": "Organization",
    "@id": input.id ?? `${input.url.replace(/\/$/, "")}/#organization`,
    name: input.name,
    url: input.url,
    logo: input.logo === undefined ? undefined : imageObject(input.logo),
    description: input.description,
    sameAs: input.sameAs?.length ? [...input.sameAs] : undefined,
  }));
}

/** A schema.org `WebSite`, with an optional sitelinks search box. */
export function website(input: WebsiteInput): JsonLdNode {
  return withContext(compact({
    "@type": "WebSite",
    "@id": input.id ?? `${input.url.replace(/\/$/, "")}/#website`,
    name: input.name,
    url: input.url,
    description: input.description,
    inLanguage: input.inLanguage,
    publisher: reference(input.publisher),
    potentialAction: input.searchUrlTemplate === undefined
      ? undefined
      : {
          "@type": "SearchAction",
          target: { "@type": "EntryPoint", urlTemplate: input.searchUrlTemplate },
          "query-input": "required name=search_term_string",
        },
  }));
}

function articleOf(type: "Article" | "BlogPosting" | "TechArticle", input: ArticleInput & { proficiencyLevel?: string; dependencies?: string }): JsonLdNode {
  return withContext(compact({
    "@type": type,
    headline: input.title,
    description: input.description,
    url: input.url,
    mainEntityOfPage: { "@type": "WebPage", "@id": input.url },
    datePublished: input.publishedAt,
    dateModified: input.modifiedAt ?? input.publishedAt,
    author: many(input.author).map(agent),
    image: input.image === undefined ? undefined : many(input.image).map(imageObject),
    articleSection: input.category,
    keywords: input.tags?.length
      ? input.tags.map((tag) => (typeof tag === "string" ? tag : tag.label))
      : undefined,
    publisher: reference(input.publisher),
    inLanguage: input.inLanguage,
    wordCount: input.wordCount,
    timeRequired: input.timeRequired,
    speakable: input.speakable?.length ? speakable(input.speakable) : undefined,
    about: input.about?.length ? input.about.map((name) => ({ "@type": "Thing", name })) : undefined,
    proficiencyLevel: input.proficiencyLevel,
    dependencies: input.dependencies,
  }));
}

/** A schema.org `SpeakableSpecification` naming CSS selectors for voice assistants and AI summaries. */
export function speakable(cssSelectors: readonly string[]): JsonLdNode {
  return {
    "@type": "SpeakableSpecification",
    cssSelector: [...cssSelectors],
  };
}

/** A schema.org `Article` from EditorialArticle-shaped data. */
export function article(input: ArticleInput): JsonLdNode {
  return articleOf("Article", input);
}

/** A schema.org `BlogPosting` (a journal entry) from EditorialArticle-shaped data. */
export function blogPosting(input: ArticleInput): JsonLdNode {
  return articleOf("BlogPosting", input);
}

/** A schema.org `TechArticle` for technical guides, references and architecture deep-dives. */
export function techArticle(input: TechArticleInput): JsonLdNode {
  return articleOf("TechArticle", input);
}

function webPageOf(
  type: "WebPage" | "CollectionPage" | "ProfilePage" | "ContactPage",
  input: WebPageInput,
): JsonLdNode {
  return withContext(compact({
    "@type": type,
    "@id": input.id ?? `${input.url.replace(/\/$/, "")}#webpage`,
    name: input.name,
    url: input.url,
    description: input.description,
    inLanguage: input.inLanguage,
    isPartOf: reference(input.isPartOf),
    breadcrumb: reference(input.breadcrumb),
    mainEntity: reference(input.mainEntity),
    speakable: input.speakable?.length ? speakable(input.speakable) : undefined,
    datePublished: input.datePublished,
    dateModified: input.dateModified,
  }));
}

/** A schema.org `WebPage` node with optional speakable selectors and site references. */
export function webPage(input: WebPageInput): JsonLdNode {
  return webPageOf("WebPage", input);
}

/** A schema.org `CollectionPage` for blog archives, category indexes and catalogues. */
export function collectionPage(input: WebPageInput): JsonLdNode {
  return webPageOf("CollectionPage", input);
}

/** A schema.org `ProfilePage` for team member or author pages. */
export function profilePage(input: WebPageInput): JsonLdNode {
  return webPageOf("ProfilePage", input);
}

/** A schema.org `ContactPage` for contact and support surfaces. */
export function contactPage(input: WebPageInput): JsonLdNode {
  return webPageOf("ContactPage", input);
}

/** A schema.org `ItemList` for ordered archives, feature sets, team rosters and product grids. */
export function itemList(
  entries: readonly ItemListEntry[],
  options: { name?: string; origin?: string } = {},
): JsonLdNode {
  return withContext(compact({
    "@type": "ItemList",
    name: options.name,
    numberOfItems: entries.length,
    itemListElement: entries.map((entry, index) => compact({
      "@type": "ListItem",
      position: index + 1,
      name: entry.name,
      url: entry.url === undefined ? undefined : absoluteUrl(entry.url, options.origin),
      description: entry.description,
      item: entry.item === undefined ? undefined : reference(entry.item),
    })),
  }));
}

/** A schema.org `Person` node for authors and team members. */
export function person(input: PersonInput): JsonLdNode {
  return withContext(compact({
    "@type": "Person",
    "@id": input.id,
    name: input.name,
    jobTitle: input.jobTitle,
    description: input.description,
    url: input.url,
    image: input.image === undefined ? undefined : imageObject(input.image),
    sameAs: input.sameAs?.length ? [...input.sameAs] : undefined,
    worksFor: reference(input.worksFor),
  }));
}

/** A schema.org `AggregateRating` node for products and software applications. */
export function aggregateRating(input: AggregateRatingInput): JsonLdNode {
  return compact({
    "@type": "AggregateRating",
    ratingValue: input.ratingValue,
    reviewCount: input.reviewCount,
    ratingCount: input.ratingCount,
    bestRating: input.bestRating ?? 5,
    worstRating: input.worstRating ?? 1,
  });
}

/** A schema.org `Review` node from Testimonial or customer review data. */
export function review(input: ReviewInput): JsonLdNode {
  const reviewed = typeof input.itemReviewed === "string"
    ? { "@type": "Thing", name: input.itemReviewed }
    : compact({
        "@type": input.itemReviewed.type ?? "Thing",
        name: input.itemReviewed.name,
        url: input.itemReviewed.url,
      });
  return withContext(compact({
    "@type": "Review",
    author: agent(input.author),
    reviewBody: input.reviewBody,
    itemReviewed: reviewed,
    reviewRating: input.ratingValue === undefined
      ? undefined
      : compact({
          "@type": "Rating",
          ratingValue: input.ratingValue,
          bestRating: input.bestRating ?? 5,
          worstRating: input.worstRating ?? 1,
        }),
    datePublished: input.datePublished,
    url: input.url,
  }));
}

/** A schema.org `HowTo` node for step-by-step installation, migration or setup guides. */
export function howTo(input: HowToInput): JsonLdNode {
  return withContext(compact({
    "@type": "HowTo",
    name: input.name,
    description: input.description,
    totalTime: input.totalTime,
    image: input.image === undefined ? undefined : imageObject(input.image),
    step: input.steps.map((step, index) => compact({
      "@type": "HowToStep",
      position: index + 1,
      name: step.name,
      text: step.text,
      url: step.url,
      image: step.image === undefined ? undefined : imageObject(step.image),
    })),
  }));
}

/** A schema.org `VideoObject` node for product demos and background videos. */
export function videoObject(input: VideoObjectInput): JsonLdNode {
  return withContext(compact({
    "@type": "VideoObject",
    name: input.name,
    description: input.description,
    thumbnailUrl: [...many(input.thumbnailUrl)],
    uploadDate: input.uploadDate,
    contentUrl: input.contentUrl,
    embedUrl: input.embedUrl,
    duration: input.duration,
  }));
}

/**
 * A schema.org `FAQPage` from Faq items. Only items with a plain-text `answerText` are included,
 * because a Faq's `answer` is a snippet the builder cannot read.
 */
export function faqPage(items: readonly FaqPageItem[]): JsonLdNode {
  return withContext({
    "@type": "FAQPage",
    mainEntity: items
      .filter((item) => item.answerText !== undefined && item.answerText.trim() !== "")
      .map((item) => ({
        "@type": "Question",
        name: item.question,
        acceptedAnswer: { "@type": "Answer", text: item.answerText },
      })),
  });
}

/** A schema.org `Offer`: one machine-readable price. */
export function offer(input: OfferInput): JsonLdNode {
  return compact({
    "@type": "Offer",
    name: input.name,
    price: String(input.price),
    priceCurrency: input.currency,
    url: input.url,
    availability: `${SCHEMA_ORG}/${input.availability ?? "InStock"}`,
    priceSpecification: input.billingPeriod === undefined
      ? undefined
      : {
          "@type": "UnitPriceSpecification",
          price: String(input.price),
          priceCurrency: input.currency,
          unitText: input.billingPeriod,
        },
  });
}

/**
 * Offers from Pricing/Tier plans: one {@link offer} per plan that carries a machine-readable
 * `amount`. A plan's action `href` is resolved against `origin` when one is given.
 */
export function offersFromPlans(
  plans: readonly PlanOfferInput[],
  options: { currency: string; origin?: string; billingPeriod?: string },
): JsonLdNode[] {
  return plans
    .filter((plan) => plan.amount !== undefined)
    .map((plan) => offer({
      name: plan.name,
      price: plan.amount!,
      currency: options.currency,
      url: plan.action ? absoluteUrl(plan.action.href, options.origin) : undefined,
      billingPeriod: options.billingPeriod,
    }));
}

/** A schema.org `Product` with its offers. */
export function product(input: ProductInput): JsonLdNode {
  return withContext(compact({
    "@type": "Product",
    name: input.name,
    description: input.description,
    url: input.url,
    image: input.image === undefined ? undefined : imageObject(input.image),
    brand: input.brand === undefined ? undefined : { "@type": "Brand", name: input.brand },
    offers: [...many(input.offers)],
  }));
}

/** A schema.org `SoftwareApplication`, such as a database engine with a free tier. */
export function softwareApplication(input: SoftwareApplicationInput): JsonLdNode {
  return withContext(compact({
    "@type": "SoftwareApplication",
    name: input.name,
    description: input.description,
    url: input.url,
    applicationCategory: input.applicationCategory ?? "DeveloperApplication",
    operatingSystem: input.operatingSystem,
    offers: input.offers === undefined ? undefined : [...many(input.offers)],
    image: input.image === undefined ? undefined : imageObject(input.image),
    softwareVersion: input.softwareVersion,
    license: input.license,
    publisher: reference(input.publisher),
  }));
}

/** Several nodes as one `@graph` document, each node's own `@context` folded into the graph's. */
export function jsonLdGraph(...nodes: readonly JsonLdNode[]): JsonLdDocument {
  return {
    "@context": SCHEMA_ORG,
    "@graph": nodes.map((node) => reference(node) as JsonLdNode),
  };
}

// ---------------------------------------------------------------------------
// Validation: the required properties of each type the builders emit, after
// schema.org and the search engines' structured-data guidelines. The static
// SEO lint runs this on every JSON-LD block of every public reference route.

type Rule = (node: Record<string, unknown>, at: string) => string[];

function requires(...properties: string[]): Rule {
  return (node, at) => properties
    .filter((property) => {
      const value = node[property];
      return value === undefined || value === null || value === "" || (Array.isArray(value) && value.length === 0);
    })
    .map((property) => `${at}: ${String(node["@type"])} needs "${property}"`);
}

function absolute(property: string): Rule {
  return (node, at) => {
    const value = node[property];
    return typeof value === "string" && !isAbsoluteUrl(value)
      ? [`${at}: ${String(node["@type"])}.${property} must be an absolute URL, got "${value}"`]
      : [];
  };
}

function isoDate(property: string): Rule {
  return (node, at) => {
    const value = node[property];
    return typeof value === "string" && Number.isNaN(Date.parse(value))
      ? [`${at}: ${String(node["@type"])}.${property} is not an ISO 8601 date: "${value}"`]
      : [];
  };
}

const articleRules: Rule[] = [
  requires("headline", "datePublished", "author"),
  isoDate("datePublished"),
  isoDate("dateModified"),
  absolute("url"),
  (node, at) => typeof node.headline === "string" && node.headline.length > 110
    ? [`${at}: headline is ${node.headline.length} characters; keep it within 110`]
    : [],
];

const webPageRules: Rule[] = [requires("name"), absolute("url"), isoDate("datePublished"), isoDate("dateModified")];

/** The validation rules of every `@type` the DS builders emit, by type. */
const RULES: Record<string, readonly Rule[]> = {
  Organization: [requires("name", "url"), absolute("url")],
  WebSite: [requires("name", "url"), absolute("url")],
  WebPage: webPageRules,
  CollectionPage: webPageRules,
  ProfilePage: webPageRules,
  ContactPage: webPageRules,
  Article: articleRules,
  BlogPosting: articleRules,
  TechArticle: articleRules,
  Person: [requires("name"), absolute("url")],
  Thing: [requires("name"), absolute("url")],
  Brand: [requires("name")],
  ImageObject: [requires("url"), absolute("url")],
  SpeakableSpecification: [requires("cssSelector")],
  Rating: [requires("ratingValue")],
  AggregateRating: [
    requires("ratingValue"),
    (node, at) => node.reviewCount === undefined && node.ratingCount === undefined
      ? [`${at}: AggregateRating needs "reviewCount" or "ratingCount"`]
      : [],
  ],
  Review: [requires("author", "reviewBody", "itemReviewed"), isoDate("datePublished"), absolute("url")],
  HowTo: [
    requires("name", "step"),
    (node, at) => (Array.isArray(node.step) ? node.step : []).flatMap((step, index) => {
      const entry = step as Record<string, unknown>;
      const where = `${at}.step[${index}]`;
      return [
        ...(entry["@type"] === "HowToStep" ? [] : [`${where}: must be a HowToStep`]),
        ...(typeof entry.text === "string" && entry.text.trim() !== "" ? [] : [`${where}: HowToStep needs "text"`]),
      ];
    }),
  ],
  VideoObject: [
    requires("name", "description", "thumbnailUrl", "uploadDate"),
    isoDate("uploadDate"),
    absolute("contentUrl"),
    absolute("embedUrl"),
    (node, at) => many(node.thumbnailUrl as string | readonly string[] | undefined)
      .filter((url): url is string => typeof url === "string" && !isAbsoluteUrl(url))
      .map((url) => `${at}: VideoObject.thumbnailUrl must be an absolute URL, got "${url}"`),
  ],
  ItemList: [
    requires("itemListElement"),
    (node, at) => (Array.isArray(node.itemListElement) ? node.itemListElement : []).flatMap((entry, index) => {
      const item = entry as Record<string, unknown>;
      const where = `${at}.itemListElement[${index}]`;
      return [
        ...(item.position === index + 1 ? [] : [`${where}: position must be ${index + 1}`]),
        ...(typeof item.name === "string" && item.name !== "" ? [] : [`${where}: ListItem needs "name"`]),
        ...(item.url === undefined || (typeof item.url === "string" && isAbsoluteUrl(item.url))
          ? []
          : [`${where}: url must be an absolute URL`]),
      ];
    }),
  ],
  FAQPage: [
    requires("mainEntity"),
    (node, at) => (Array.isArray(node.mainEntity) ? node.mainEntity : []).flatMap((question, index) => {
      const entry = question as Record<string, unknown>;
      const answer = entry.acceptedAnswer as Record<string, unknown> | undefined;
      const where = `${at}.mainEntity[${index}]`;
      return [
        ...(entry["@type"] === "Question" ? [] : [`${where}: must be a Question`]),
        ...(typeof entry.name === "string" && entry.name !== "" ? [] : [`${where}: Question needs "name"`]),
        ...(answer?.["@type"] === "Answer" && typeof answer.text === "string" && answer.text !== ""
          ? []
          : [`${where}: Question needs an acceptedAnswer with "text"`]),
      ];
    }),
  ],
  BreadcrumbList: [
    requires("itemListElement"),
    (node, at) => (Array.isArray(node.itemListElement) ? node.itemListElement : []).flatMap((crumb, index) => {
      const entry = crumb as Record<string, unknown>;
      const where = `${at}.itemListElement[${index}]`;
      return [
        ...(entry.position === index + 1 ? [] : [`${where}: position must be ${index + 1}`]),
        ...(typeof entry.name === "string" && entry.name !== "" ? [] : [`${where}: ListItem needs "name"`]),
        ...(entry.item === undefined || (typeof entry.item === "string" && isAbsoluteUrl(entry.item))
          ? []
          : [`${where}: item must be an absolute URL`]),
      ];
    }),
  ],
  Product: [requires("name", "offers")],
  Offer: [
    requires("price", "priceCurrency"),
    (node, at) => typeof node.priceCurrency === "string" && !/^[A-Z]{3}$/.test(node.priceCurrency)
      ? [`${at}: priceCurrency must be an ISO 4217 code, got "${node.priceCurrency}"`]
      : [],
    (node, at) => typeof node.price === "string" && !/^\d+(\.\d+)?$/.test(node.price)
      ? [`${at}: price must be machine-readable digits, got "${node.price}"`]
      : [],
  ],
  SoftwareApplication: [
    requires("name", "applicationCategory", "operatingSystem", "offers"),
    absolute("url"),
  ],
};

/** The `@type`s this validator has rules for. */
export const STRUCTURED_DATA_TYPES = Object.keys(RULES) as readonly string[];

function nodesOf(document: unknown): Record<string, unknown>[] {
  if (Array.isArray(document)) return document.flatMap(nodesOf);
  if (typeof document !== "object" || document === null) return [];
  const graph = (document as Record<string, unknown>)["@graph"];
  return Array.isArray(graph) ? graph.flatMap(nodesOf) : [document as Record<string, unknown>];
}

/** The top-level `@type`s a JSON-LD document declares, `@graph` members included. */
export function structuredDataTypes(document: unknown): string[] {
  return nodesOf(document).flatMap((node) => many(node["@type"] as string | readonly string[]));
}

function isTypedNode(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value) && "@type" in value;
}

const NESTED_NODE_FIELDS = ["offers", "author", "publisher", "review", "aggregateRating", "reviewRating", "speakable"] as const;

function validateNode(node: Record<string, unknown>, at: string): string[] {
  const types = many(node["@type"] as string | readonly string[] | undefined).filter(Boolean);
  if (types.length === 0) return [`${at}: node has no "@type"`];
  const issues = types.flatMap((type) => {
    const rules = RULES[type as string];
    return rules ? rules.flatMap((rule) => rule(node, at)) : [`${at}: no validation rule for @type "${String(type)}"`];
  });
  for (const field of NESTED_NODE_FIELDS) {
    const nested = node[field];
    if (nested === undefined || (field === "offers" && node["@type"] === "Offer")) continue;
    const entries = many(nested as unknown | readonly unknown[]);
    for (const [index, entry] of entries.entries()) {
      if (isTypedNode(entry)) {
        const path = Array.isArray(nested) ? `${at}.${field}[${index}]` : `${at}.${field}`;
        issues.push(...validateNode(entry, path));
      }
    }
  }
  return issues;
}

/**
 * Every rule a JSON-LD document breaks; an empty list means it validates. Checks the top-level
 * `@context`, then each node (`@graph` members included) against the required properties of
 * its `@type`, recursing into offers. A `@type` without rules is reported rather than passed.
 */
export function validateStructuredData(document: unknown): string[] {
  if (typeof document !== "object" || document === null) return ["document is not a JSON object"];
  const roots = Array.isArray(document) ? document : [document];
  const issues: string[] = [];
  for (const [index, root] of roots.entries()) {
    const context = (root as Record<string, unknown>)["@context"];
    if (context !== SCHEMA_ORG && context !== "http://schema.org" && context !== `${SCHEMA_ORG}/`) {
      issues.push(`[${index}]: "@context" must be "${SCHEMA_ORG}"`);
    }
    nodesOf(root).forEach((node, position) => issues.push(...validateNode(node, `[${index}].${position}`)));
  }
  return issues;
}
