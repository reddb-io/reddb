import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";

/**
 * Token-backed article summaries composed around canonical collection
 * surfaces. A post title is the Theme's heading role, its excerpt the body
 * role and its metadata the caption role.
 */
export const blogSummary = tv({
  slots: {
    root: "w-full",
    list: "list-none",
    post: "min-w-0",
    card: "h-full overflow-hidden transition-[transform,translate,box-shadow] duration-[var(--reddb-motion-slide-duration)] ease-[var(--reddb-easing-spring)] hover:translate-y-[var(--reddb-motion-hover-lift)]",
    media: "overflow-hidden [&_img]:h-auto [&_img]:w-full",
    content: "min-w-0",
    metadata: "flex flex-wrap gap-[var(--reddb-spatial-gap-sm)] text-caption text-ink-muted",
    title: "m-0 text-heading text-foreground",
    excerpt: "m-0 text-body text-foreground",
  },
}, typeRoleMerge);

/** Density-owned FAQ spacing around the canonical Accordion contract. */
export const faq = tv({
  slots: {
    root: "w-full [content-visibility:auto]",
    accordion: "min-w-0",
    trigger: "min-h-[var(--reddb-spatial-control-height-lg)] gap-[var(--reddb-spatial-gap-md)] py-[var(--reddb-spatial-inset-md)] text-foreground [--reddb-composition-accordion-label-ws:normal] [--reddb-composition-accordion-label-ov:visible] [--reddb-composition-accordion-label-to:clip] [--reddb-composition-accordion-label-size:var(--reddb-type-body-font-size)] [--reddb-composition-accordion-label-lh:var(--reddb-type-body-line-height)]",
    content: "max-w-prose pb-[var(--reddb-spatial-inset-lg)] text-body text-ink-muted",
    native: "min-w-0 divide-y divide-muted border-y border-muted",
    nativeItem: "group min-w-0",
    nativeTrigger: "flex min-h-[var(--reddb-spatial-control-height-lg)] w-full cursor-pointer list-none items-center gap-[var(--reddb-spatial-gap-md)] py-[var(--reddb-spatial-inset-md)] text-left text-body font-medium text-foreground hover:bg-state-hover focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus [&::-webkit-details-marker]:hidden",
    nativeLabel: "min-w-0 wrap-break-word",
    nativeContent: "max-w-prose pb-[var(--reddb-spatial-inset-lg)] text-body text-ink-muted",
    nativeIndicator: "ml-auto shrink-0 text-ink-muted transition-[transform,rotate] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] group-open:rotate-180 motion-reduce:transition-none",
  },
}, typeRoleMerge);

/** Presentation only; canonical Tabs owns selection and keyboard behavior. */
export const hoverGallery = tv({
  slots: {
    root: "min-w-0",
    tabs: "min-w-0",
    panel:
      "min-h-[var(--reddb-spatial-control-height-lg)] opacity-100 transition-[opacity,clip-path] duration-[var(--reddb-motion-slide-duration)] ease-[var(--reddb-easing-spring)] data-[state=inactive]:opacity-0 data-[state=inactive]:[clip-path:inset(0_2%_0_0)] data-[state=active]:[clip-path:inset(0)] motion-reduce:transition-none",
  },
});

export type BlogSummaryVariants = VariantProps<typeof blogSummary>;
export type FaqVariants = VariantProps<typeof faq>;
export type HoverGalleryVariants = VariantProps<typeof hoverGallery>;
