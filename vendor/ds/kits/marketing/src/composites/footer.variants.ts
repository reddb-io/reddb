import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";

/**
 * Token-backed footer regions with no Theme, Color Scheme, or Density choice.
 *
 * The footer is laid out in its page, not positioned against the viewport, so
 * it answers to its own width: its link columns step at the `2xl`
 * (42rem) and `5xl` (64rem) container sizes, and the mega arrangement puts the
 * organisation beside its columns from `5xl`. A footer that spans the window
 * steps where the former viewport breakpoints did.
 *
 * It owns its section inset and the layout rhythm between its regions;
 * a column label is the Theme's eyebrow; and a link
 * draws the ink focus outline.
 */
export const footer = tv({
  slots: {
    root: "@container/footer w-full border-t border-muted bg-background text-foreground [content-visibility:auto]",
    container: "grid gap-[var(--reddb-spatial-layout-gap-lg)] py-[var(--reddb-spatial-section-inset)]",
    content: "flex flex-wrap items-start justify-between gap-[var(--reddb-spatial-layout-gap-lg)]",
    brand: "min-w-0 shrink-0",
    navigation: "min-w-0",
    columns: "grid gap-[var(--reddb-spatial-layout-gap-md)] @2xl/footer:grid-cols-2 @5xl/footer:grid-cols-3",
    column: "min-w-0",
    columnLabel: "mb-[var(--reddb-spatial-layout-gap-sm)] text-eyebrow uppercase text-ink-muted",
    links: "grid list-none gap-[var(--reddb-spatial-gap-sm)]",
    // Rest, hover, pressed and focus: the quiet-control contract (wave 6A).
    link: "block rounded-md px-[var(--reddb-spatial-inset-sm)] py-[var(--reddb-spatial-inset-sm)] text-caption",
    description: "mt-1 block text-caption text-ink-muted",
    // Legal copy is conventionally a `<small>`. The region already sets it in
    // the caption role, so a `<small>` keeps that size instead of the UA's
    // `smaller`, which lands between two steps of the Brand scale.
    legal: [
      "flex flex-wrap items-center gap-[var(--reddb-spatial-gap-md)]",
      "border-t border-muted pt-[var(--reddb-spatial-inset-sm)] text-caption text-ink-muted",
      "[&_small]:[font-size:inherit]",
    ].join(" "),
  },
  variants: {
    variant: {
      default: {},
      mega: {
        content: "grid grid-cols-1 @5xl/footer:grid-cols-[minmax(12rem,1fr)_minmax(0,3fr)]",
        navigation: "w-full",
      },
    },
  },
  defaultVariants: { variant: "default" },
}, typeRoleMerge);

export type FooterVariants = VariantProps<typeof footer>;
