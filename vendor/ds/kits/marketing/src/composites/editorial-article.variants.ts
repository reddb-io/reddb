import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";

/**
 * A long-form reading surface.
 *
 * The article owns its section inset and the layout rhythm between its parts;
 * its title and description are the Theme's title and lead roles (Marketing's
 * lead is its body; Article's a step above its body), its
 * metadata and kickers the eyebrow role, so the Marketing Theme's scale sets
 * the hierarchy instead of overrides reaching into another component.
 * Its body composes the Base Prose, so a document reads the same here as
 * anywhere else.
 */
export const editorialArticle = tv({
  slots: {
    root: "border-b border-muted bg-background text-foreground",
    container: "min-w-0 max-w-[52rem] py-[var(--reddb-spatial-section-inset)]",
    header: "border-b border-muted pb-[var(--reddb-spatial-layout-gap-lg)]",
    // The article's metadata stays mono, with the code it sits above: set in
    // the body face, the uppercase line is ~17% wider in the metric-matched
    // fallback (Arial's capitals are wider than Space Grotesk's), wraps to two
    // lines on a phone before the face arrives, and shifts the title (CLS).
    // The mono fallback matches JetBrains Mono's advance exactly (wave 5D).
    meta: "m-0 font-code text-eyebrow uppercase text-ink-muted",
    heading: "mt-[var(--reddb-spatial-layout-gap-md)] flex flex-col gap-[var(--reddb-spatial-layout-gap-sm)]",
    title: "m-0 max-w-[16ch]",
    // The Theme's reading measure: 65ch, 68ch in the Article Theme.
    description: "m-0 max-w-[var(--reddb-theme-measure,var(--reddb-container-prose))] text-lead",
    // The body is the Base Prose: element styling, rhythm and the reading
    // measure are its own. The article adds only its vertical inset and the
    // frame its figures give a BackgroundImage.
    prose:
      "py-[var(--reddb-spatial-layout-gap-lg)] [&_figure_[data-background-image]]:border [&_figure_[data-background-image]]:border-muted [&_figure_[data-background-image]]:bg-elevation-raised-surface",
    tags:
      "flex flex-wrap gap-[var(--reddb-spatial-gap-md)] border-t border-muted pt-[var(--reddb-spatial-layout-gap-md)] font-code text-eyebrow uppercase",
    tag: "text-ink-muted",
    engagement: "mt-[var(--reddb-spatial-layout-gap-lg)]",
    related:
      "mt-[var(--reddb-spatial-section-gap)] border-t border-muted pt-[var(--reddb-spatial-layout-gap-lg)]",
    relatedKicker: "m-0",
    relatedHeading: "m-0 mt-[var(--reddb-spatial-layout-gap-sm)]",
  },
}, typeRoleMerge);

export type EditorialArticleVariants = VariantProps<typeof editorialArticle>;
