import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { typeRoleMerge } from "@reddb-io/design-system/base/recipes";

/**
 * A semantic quotation whose appearance remains entirely scope-owned. The
 * quote reads in the Theme's heading role, so the Marketing scale gives it
 * weight; the attribution in the body and caption roles.
 */
export const testimonial = tv({
  slots: {
    root: "w-full",
    card: "w-full",
    content: "min-w-0",
    quote: "m-0 text-heading text-foreground",
    attribution: "not-italic",
    person: "min-w-0",
    author: "m-0 text-body font-medium text-foreground",
    role: "m-0 text-caption text-ink-muted",
    actions: "flex flex-wrap items-center gap-[var(--reddb-spatial-gap-md)]",
  },
}, typeRoleMerge);

export type TestimonialVariants = VariantProps<typeof testimonial>;
