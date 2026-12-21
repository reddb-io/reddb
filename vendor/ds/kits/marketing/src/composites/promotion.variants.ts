import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { promotionSpec } from "./promotion.spec-recipe";

/**
 * A promotional offer on a plain card. The Spec (promotion.spec.json) owns the
 * geometry and the `size` scale: the copy's inset, the rhythm between copy and
 * action and inside the heading group, and the title role. The offer answers
 * to its own width: copy and media share a row from the `2xl` container step
 * (42rem).
 */
export const promotion = tv(
  {
    extend: promotionSpec,
    slots: {
      frame: "@container/promotion w-full min-w-0",
      layout: "",
      title: "m-0",
      description: "m-0 max-w-prose",
    },
    variants: {
      media: { true: { layout: "@2xl/promotion:grid-cols-2" }, false: {} },
    },
    defaultVariants: { size: "md", media: false },
  },
  typeRoleMerge,
);

/** The HeroCta size each Promotion size gives its action. */
export const PROMOTION_ACTION_SIZE = { xs: "xs", sm: "sm", md: "md", lg: "lg" } as const;

export type PromotionVariants = VariantProps<typeof promotion>;
