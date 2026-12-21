// The Marketing Kit's public surface. Base arrives through kit inheritance and
// remains at the explicit `/base` subpath; this child exports additions only.

import type { PurposeCategory } from "@reddb-io/design-system/base";

export { default as BackgroundImage } from "./primitives/BackgroundImage.svelte";
export { default as BackgroundVideo } from "./primitives/BackgroundVideo.svelte";
export { default as Typing } from "./primitives/Typing.svelte";
export { default as JsonLd } from "./primitives/JsonLd.svelte";
export { default as SeoHead } from "./composites/SeoHead.svelte";
export type {
  SeoAlternate,
  SeoArticle,
  SeoFeed,
  SeoImage,
  SeoTwitter,
  SeoType,
} from "./composites/SeoHead.svelte";
// The SEO head's limits, Structured Data and HTML auditor. `breadcrumbList` and
// the serializer live in Base beside Breadcrumbs, which emits through them.
export {
  SEO_LIMITS,
  SEO_ROBOTS_INDEX,
  SEO_ROBOTS_NOINDEX,
  formatRobots,
  formatSeoTitle,
  hreflangToOgLocale,
  validateSeo,
  warnSeo,
  type SeoFields,
  type SeoIssue,
  type SeoRobotsOptions,
} from "./seo";
export {
  auditDocumentSeo,
  type SeoAuditIssue,
  type SeoAuditOptions,
  type SeoAuditPillar,
  type SeoAuditReport,
  type SeoAuditSeverity,
  type SeoHeadingNode,
  type SeoLandmarkEntry,
  type SeoSchemaSummary,
} from "./seo-audit";
export {
  STRUCTURED_DATA_TYPES,
  aggregateRating,
  article,
  blogPosting,
  collectionPage,
  contactPage,
  faqPage,
  howTo,
  itemList,
  jsonLdGraph,
  offer,
  offersFromPlans,
  organization,
  person,
  product,
  profilePage,
  review,
  softwareApplication,
  speakable,
  structuredDataTypes,
  techArticle,
  validateStructuredData,
  videoObject,
  webPage,
  website,
  type AggregateRatingInput,
  type ArticleInput,
  type FaqPageItem,
  type HowToInput,
  type HowToStepInput,
  type ItemListEntry,
  type OfferInput,
  type OrganizationInput,
  type PersonInput,
  type PlanOfferInput,
  type ProductInput,
  type ReviewInput,
  type SoftwareApplicationInput,
  type StructuredAgent,
  type StructuredImage,
  type TechArticleInput,
  type VideoObjectInput,
  type WebPageInput,
  type WebsiteInput,
} from "./structured-data";
export {
  getWebMcpContext,
  registerWebMcpTools,
  type WebMcpContext,
  type WebMcpTool,
} from "./webmcp";
export {
  DEFAULT_PARALLAX_SPEED,
  parallax,
  parallaxOffset,
  type ParallaxConfig,
  type ParallaxOptions,
} from "./parallax";
export {
  DEFAULT_MAGNETIC_MAX_DISTANCE,
  DEFAULT_MAGNETIC_STRENGTH,
  magnetic,
  type MagneticConfig,
  type MagneticOptions,
} from "./magnetic";

export { default as Banner } from "./composites/Banner.svelte";
export { default as BentoGrid } from "./composites/BentoGrid.svelte";
export { default as BlogCarousel } from "./composites/BlogCarousel.svelte";
export { default as BlogArchive } from "./composites/BlogArchive.svelte";
export { default as BlogHero } from "./composites/BlogHero.svelte";
export { default as BlogSummary } from "./composites/BlogSummary.svelte";
export { default as CategoryChip } from "./composites/CategoryChip.svelte";
export { default as CategoryChipNav } from "./composites/CategoryChipNav.svelte";
export { default as ComparisonTable } from "./composites/ComparisonTable.svelte";
export { default as Contact } from "./composites/Contact.svelte";
export { default as ContentSection } from "./composites/ContentSection.svelte";
export { default as Faq } from "./composites/Faq.svelte";
export { default as FeatureGrid } from "./composites/FeatureGrid.svelte";
export { default as FeatureSection } from "./composites/FeatureSection.svelte";
export { default as FlipCard } from "./composites/FlipCard.svelte";
export { default as PerspectiveCarousel } from "./composites/PerspectiveCarousel.svelte";
export { flipCard, perspectiveCarousel } from "./composites/lab-interactions.variants";
export { default as Footer } from "./composites/Footer.svelte";
export { default as EditorialArticle } from "./composites/EditorialArticle.svelte";
export { default as Hero } from "./composites/Hero.svelte";
export type {
  HeroEyebrowStyle,
  HeroMediaFrame,
  HeroMediaSpan,
  HeroScale,
} from "./composites/Hero.svelte";
export { default as HeroCta } from "./composites/HeroCta.svelte";
export { default as HeroSection } from "./composites/HeroSection.svelte";
export { default as Hover3D } from "./composites/Hover3D.svelte";
export { default as HoverGallery } from "./composites/HoverGallery.svelte";
export { default as LogoCloud } from "./composites/LogoCloud.svelte";
export { default as Megamenu } from "./composites/Megamenu.svelte";
export { default as NewsletterSignup } from "./composites/NewsletterSignup.svelte";
export { default as ParallaxLayer } from "./primitives/ParallaxLayer.svelte";
export { default as ParallaxScene } from "./primitives/ParallaxScene.svelte";
export { default as Pricing } from "./composites/Pricing.svelte";
export { default as Promotion } from "./composites/Promotion.svelte";
export { default as ScrollDeck } from "./primitives/ScrollDeck.svelte";
export { default as SiteHeader } from "./composites/SiteHeader.svelte";
export { default as StatBand } from "./composites/StatBand.svelte";
export { default as StackCompare } from "./composites/StackCompare.svelte";
export { default as Team } from "./composites/Team.svelte";
export { default as TechnicalList } from "./composites/TechnicalList.svelte";
export { default as TerminalDemo } from "./primitives/TerminalDemo.svelte";
export { default as Testimonial } from "./composites/Testimonial.svelte";
export { default as TextRotate } from "./composites/TextRotate.svelte";
export { default as Tier } from "./composites/Tier.svelte";
export { default as VisualAura } from "./composites/VisualAura.svelte";
export type { BentoGridItem } from "./composites/BentoGrid.svelte";
export type { BlogCarouselItem } from "./composites/BlogCarousel.svelte";
export type { BlogArchivePost } from "./composites/BlogArchive.svelte";
export type { BlogSummaryPost } from "./composites/BlogSummary.svelte";
export type { CategoryChipItem } from "./composites/CategoryChip.svelte";
export type {
  ComparisonTableCompetitor,
  ComparisonTableFeature,
} from "./composites/ComparisonTable.svelte";
export type { ContactField } from "./composites/Contact.svelte";
export type { FaqItem } from "./composites/Faq.svelte";
export type { FeatureGridItem, FeatureGridVariant } from "./composites/FeatureGrid.svelte";
export type { FooterColumn, FooterItem, FooterVariant } from "./composites/Footer.svelte";
export type {
  EditorialArticleStructuredData,
  EditorialArticleTag,
} from "./composites/EditorialArticle.svelte";
export type { HeroSectionCta } from "./composites/HeroSection.svelte";
export type { HoverGalleryImage, HoverGalleryItem } from "./composites/HoverGallery.svelte";
export type { LogoCloudItem } from "./composites/LogoCloud.svelte";
export type {
  MegamenuGroup,
  MegamenuItem,
  MegamenuPrimaryAction,
  MegamenuVariant,
} from "./composites/Megamenu.svelte";
export type {
  NewsletterSignupPlacement,
  NewsletterSignupStatus,
} from "./composites/NewsletterSignup.svelte";
export type {
  PricingFeature,
  PricingPlan,
  PricingStructuredData,
} from "./composites/Pricing.svelte";
export type { ScrollDeckEffect, ScrollDeckSlide } from "./primitives/ScrollDeck.svelte";
export type { SiteHeaderItem, SiteHeaderVariant } from "./composites/SiteHeader.svelte";
export type {
  StatBandColumns,
  StatBandItem,
  StatBandLayout,
} from "./composites/StatBand.svelte";
export type { StackCompareItem } from "./composites/StackCompare.svelte";
export type {
  TerminalDemoAnswer,
  TerminalDemoLine,
  TerminalDemoLineKind,
} from "./primitives/TerminalDemo.svelte";
export type { TeamMember } from "./composites/Team.svelte";
export type {
  TechnicalListInk,
  TechnicalListItem,
} from "./composites/TechnicalList.svelte";
export type { TextRotatePhrase } from "./composites/TextRotate.svelte";
export type { VisualAuraGlow } from "./composites/decorative-motion.variants";
export type { TierCta } from "./composites/Tier.svelte";
export type {
  BackgroundImageFit,
  BackgroundImageScrim,
} from "./primitives/BackgroundImage.svelte";
export {
  BENTO_GRID_ITEM_SIZES,
  bentoGrid,
  bentoGridItem,
  type BentoGridItemSize,
  type BentoGridItemVariants,
  type BentoGridVariants,
} from "./composites/bento-grid.variants";
export {
  comparisonTable,
  type ComparisonTableVariants,
} from "./composites/comparison-table.variants";
export {
  contentSection,
  type ContentSectionVariants,
} from "./composites/content-section.variants";
export {
  editorialArticle,
  type EditorialArticleVariants,
} from "./composites/editorial-article.variants";
export {
  blogCarousel,
  blogHero,
  categoryChip,
  categoryChipNav,
  type BlogCarouselVariants,
  type BlogHeroVariants,
  type CategoryChipNavVariants,
  type CategoryChipVariants,
} from "./composites/editorial.variants";
export {
  blogSummary,
  faq,
  hoverGallery,
  type BlogSummaryVariants,
  type FaqVariants,
  type HoverGalleryVariants,
} from "./composites/content-discovery.variants";
export {
  contact,
  newsletterSignup,
  pricing,
  type ContactVariants,
  type NewsletterSignupVariants,
  type PricingVariants,
} from "./composites/conversion.variants";
export {
  FEATURE_SECTION_MEDIA_SIDES,
  featureSection,
  type FeatureSectionMediaSide,
  type FeatureSectionVariants,
} from "./composites/feature-section.variants";
export { featureGrid, type FeatureGridVariants } from "./composites/feature-grid.variants";
export { footer, type FooterVariants } from "./composites/footer.variants";
export { heroSection, type HeroSectionVariants } from "./composites/hero-section.variants";
export { logoCloud, type LogoCloudVariants } from "./composites/logo-cloud.variants";
export { megamenu, type MegamenuVariants } from "./composites/megamenu.variants";
export { siteHeader, type SiteHeaderVariants } from "./composites/site-header.variants";
export { statBand, type StatBandVariants } from "./composites/stat-band.variants";
export { team, type TeamVariants } from "./composites/team.variants";
export { testimonial, type TestimonialVariants } from "./composites/testimonial.variants";
export { tier, type TierVariants } from "./composites/tier.variants";

/** Every explicitly named component added by the Marketing Kit. */
export const MARKETING_COMPONENTS = [
  "BackgroundImage",
  "BackgroundVideo",
  "Banner",
  "BentoGrid",
  "BlogArchive",
  "BlogCarousel",
  "BlogHero",
  "BlogSummary",
  "CategoryChip",
  "CategoryChipNav",
  "ComparisonTable",
  "Contact",
  "ContentSection",
  "EditorialArticle",
  "Faq",
  "FeatureGrid",
  "FeatureSection",
  "FlipCard",
  "Footer",
  "Hero",
  "HeroCta",
  "HeroSection",
  "Hover3D",
  "HoverGallery",
  "JsonLd",
  "LogoCloud",
  "Megamenu",
  "NewsletterSignup",
  "ParallaxLayer",
  "ParallaxScene",
  "PerspectiveCarousel",
  "Pricing",
  "Promotion",
  "ScrollDeck",
  "SeoHead",
  "SiteHeader",
  "StatBand",
  "StackCompare",
  "Team",
  "TechnicalList",
  "TerminalDemo",
  "Testimonial",
  "TextRotate",
  "Tier",
  "Typing",
  "VisualAura",
] as const;

export type MarketingComponentName = (typeof MARKETING_COMPONENTS)[number];

/**
 * The purpose of every Marketing specialization. daisyUI sections are kept
 * where available; Tailwind Plus page-section directions are resolved into
 * the same purpose vocabulary here rather than in a consuming showcase.
 */
export const MARKETING_COMPONENT_PURPOSES = {
  BackgroundImage: "Data display",
  BackgroundVideo: "Data display",
  Banner: "Feedback",
  BentoGrid: "Layout",
  BlogArchive: "Data display",
  BlogCarousel: "Data display",
  BlogHero: "Layout",
  BlogSummary: "Data display",
  CategoryChip: "Navigation",
  CategoryChipNav: "Navigation",
  ComparisonTable: "Data display",
  Contact: "Data input",
  ContentSection: "Layout",
  EditorialArticle: "Layout",
  Faq: "Data display",
  FeatureGrid: "Layout",
  FeatureSection: "Layout",
  FlipCard: "Data display",
  Footer: "Layout",
  Hero: "Layout",
  HeroCta: "Layout",
  HeroSection: "Layout",
  Hover3D: "Data display",
  HoverGallery: "Data display",
  JsonLd: "Data display",
  LogoCloud: "Data display",
  Megamenu: "Navigation",
  NewsletterSignup: "Data input",
  ParallaxLayer: "Layout",
  ParallaxScene: "Layout",
  PerspectiveCarousel: "Data display",
  Pricing: "Data display",
  Promotion: "Data display",
  ScrollDeck: "Layout",
  SeoHead: "Data display",
  SiteHeader: "Navigation",
  StatBand: "Data display",
  StackCompare: "Data display",
  Team: "Data display",
  TechnicalList: "Data display",
  TerminalDemo: "Data display",
  Testimonial: "Data display",
  TextRotate: "Data display",
  Tier: "Data display",
  Typing: "Data display",
  VisualAura: "Data display",
} as const satisfies Record<MarketingComponentName, PurposeCategory>;
