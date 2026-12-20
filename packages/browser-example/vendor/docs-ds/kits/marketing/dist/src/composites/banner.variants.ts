import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { bannerSpec } from "./banner.spec-recipe";

/**
 * A caller-authored announcement on a card. The Spec (banner.spec.json) owns
 * the geometry and the `size` scale: the card's inset, the rhythm between the
 * copy and the dismissal control and inside the copy, and the title and body
 * roles.
 */
export const banner = tv(
  {
    extend: bannerSpec,
    slots: {
      title: "m-0",
    },
  },
  typeRoleMerge,
);

/** The Base Button size each Banner size gives its dismissal control. */
export const BANNER_DISMISS_SIZE = { xs: "xs", sm: "sm", md: "sm", lg: "md" } as const;

/** The Base Heading role each Banner size gives its title; the Spec's role class refines it. */
export const BANNER_TITLE_ROLE = { xs: "heading", sm: "heading", md: "heading", lg: "title" } as const;

export type BannerVariants = VariantProps<typeof banner>;
