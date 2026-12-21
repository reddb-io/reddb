import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";

/**
 * Cover-led editorial feature whose complete surface is one link target.
 *
 * The link is the size container and its layout an inner grid (a box cannot
 * query its own width): the cover sits beside the story from the
 * `2xl` container step (42rem). Type is the Theme's: eyebrow,
 * title and body roles.
 */
export const blogHero = tv({
  slots: {
    root: "@container/blog-hero group relative block w-full min-w-0 rounded-lg bg-background text-foreground no-underline transition-[transform,translate,box-shadow] duration-[var(--reddb-motion-slide-duration)] ease-[var(--reddb-easing-spring)] hover:translate-y-[var(--reddb-motion-hover-lift)] reddb-lift-reach",
    layout: "grid min-w-0 @2xl/blog-hero:grid-cols-2 overflow-hidden rounded-lg",
    media: "min-h-[var(--reddb-spatial-control-height-lg)] overflow-hidden [&_img]:h-full [&_img]:w-full [&_img]:object-cover",
    content: "flex min-w-0 flex-col justify-end gap-[var(--reddb-spatial-gap-md)] p-[var(--reddb-spatial-inset-lg)]",
    eyebrow: "m-0 text-eyebrow uppercase text-ink-muted",
    title: "m-0 text-balance text-title",
    excerpt: "m-0 text-pretty text-body text-foreground",
  },
}, typeRoleMerge);

/**
 * Native horizontal editorial rail; consumers may progressively enhance outside it.
 *
 * A card's share of the rail follows the rail's own width: most of
 * it in a narrow rail, under half from the `3xl` container step (48rem).
 */
export const blogCarousel = tv({
  slots: {
    root: "@container/blog-carousel w-full min-w-0",
    track: "m-0 flex list-none gap-[var(--reddb-spatial-gap-lg)] overflow-x-auto p-0 pb-[var(--reddb-spatial-inset-sm)]",
    item: "min-w-[min(85%,24rem)] flex-none @3xl/blog-carousel:min-w-[min(45%,28rem)]",
    card: "h-full transition-[transform,translate,box-shadow] duration-[var(--reddb-motion-slide-duration)] ease-[var(--reddb-easing-spring)] hover:translate-y-[var(--reddb-motion-hover-lift)]",
    media: "overflow-hidden rounded-lg [&_img]:h-auto [&_img]:w-full",
    content: "flex min-w-0 flex-col gap-[var(--reddb-spatial-gap-sm)] p-[var(--reddb-spatial-inset-md)]",
    category: "m-0 text-eyebrow uppercase text-ink-muted",
    title: "m-0 text-heading text-foreground",
    excerpt: "m-0 text-caption text-foreground",
  },
}, typeRoleMerge);

/** Counted category filters use links, leaving filtering and routing with the page. */
export const categoryChip = tv({
  slots: {
    root: "inline-flex min-h-[var(--reddb-spatial-control-height-sm)] items-center gap-[var(--reddb-spatial-gap-sm)] rounded-full border border-control-edge px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-inset-sm)] text-label no-underline transition-[transform,scale] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] active:scale-[var(--reddb-motion-press-scale)] reddb-press-reach focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
    count: "min-w-[2ch] text-center text-ink-muted",
  },
  variants: {
    active: {
      // The current category wears the shared selection language: a neutral
      // surface, full-weight ink, and a 2px ink underline under its
      // name — never a red fill (DESIGN.md, "Interactive states").
      true: {
        root: "bg-state-selected text-foreground underline decoration-foreground decoration-2 underline-offset-[var(--reddb-spatial-gap-sm)]",
        count: "inline-block text-foreground",
      },
      false: { root: "bg-background text-foreground" },
    },
  },
  defaultVariants: { active: false },
});

export const categoryChipNav = tv({
  slots: {
    // The row scrolls inside the width it is given: in a parent
    // that sizes to content the root would otherwise grow to the whole list.
    root: "w-full min-w-0 max-w-full overflow-x-auto",
    list: "m-0 flex w-max list-none gap-[var(--reddb-spatial-gap-sm)] p-0",
  },
});

export type BlogHeroVariants = VariantProps<typeof blogHero>;
export type BlogCarouselVariants = VariantProps<typeof blogCarousel>;
export type CategoryChipVariants = VariantProps<typeof categoryChip>;
export type CategoryChipNavVariants = VariantProps<typeof categoryChipNav>;
