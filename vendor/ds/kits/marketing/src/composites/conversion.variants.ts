import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";

/**
 * Token-only arrangement for a canonical pricing comparison table.
 *
 * The comparison answers to its own width, not the window's: below
 * the `2xl` container step the plan columns cannot all fit, so the table
 * scrolls with snap points and a hint says so; from `2xl` up the hint goes.
 */
export const pricing = tv({
  slots: {
    root: "@container/pricing flex w-full min-w-0 flex-col gap-[var(--reddb-spatial-layout-gap-sm)]",
    hint: "m-0 text-caption text-ink-muted @2xl/pricing:hidden",
    scroller: "@max-2xl/pricing:snap-x @max-2xl/pricing:snap-mandatory",
    snap: "@max-2xl/pricing:snap-start",
  },
}, typeRoleMerge);

/**
 * Token-only arrangement around the canonical newsletter Form contract.
 *
 * The Form owns the rhythm between its rows, so no placement
 * re-spaces it. The inline placement steps intrinsically on the width it is
 * given: the intro, the field and the action share a row while
 * their minimum widths fit, and wrap otherwise, in a footer column as on a
 * page. It declares no size container, because inside a shrink-to-fit parent
 * (a footer's brand column) a contained root would collapse.
 */
export const newsletterSignup = tv({
  slots: {
    root: "flex w-full min-w-0 flex-col",
    intro: "flex min-w-0 flex-col gap-[var(--reddb-spatial-layout-gap-sm)]",
    headline: "m-0",
    description: "m-0 text-ink-muted",
    field: "min-w-0 flex-1",
    actions: "flex shrink-0 items-center gap-[var(--reddb-spatial-gap-sm)]",
  },
  variants: {
    placement: {
      inline: {
        root: "flex-row flex-wrap items-end",
        intro: "grow basis-[var(--reddb-container-xs)]",
        field: "grow basis-[var(--reddb-container-3xs)]",
      },
      "end-of-content": {
        root: "rounded-lg border border-muted p-[var(--reddb-spatial-inset-lg)]",
      },
      "empty-state": {
        root: "items-center rounded-lg border border-dashed border-muted p-[var(--reddb-spatial-inset-lg)] text-center",
        intro: "items-center",
        field: "w-full max-w-md",
      },
    },
  },
  defaultVariants: { placement: "inline" },
}, typeRoleMerge);

/**
 * Token-only arrangement around the canonical contact Form contract. The Form
 * spaces its rows from the layout tier; the fields keep the same field-to-field
 * rhythm inside their group.
 */
export const contact = tv({
  slots: {
    root: "flex w-full min-w-0 flex-col",
    error: "m-0 font-medium text-feedback-danger-foreground",
    fields: "flex min-w-0 flex-col gap-[var(--reddb-spatial-layout-gap-md)]",
    actions: "flex flex-wrap items-center justify-end gap-[var(--reddb-spatial-gap-md)]",
  },
}, typeRoleMerge);

export type PricingVariants = VariantProps<typeof pricing>;
export type NewsletterSignupVariants = VariantProps<typeof newsletterSignup>;
export type ContactVariants = VariantProps<typeof contact>;
