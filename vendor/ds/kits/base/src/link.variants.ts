import { linkSpec } from "./link.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

// A link that stands on its own — a call to action, a card's title, a list of
// destinations — is a pointer target, so its hit area reaches the target floor
// (24px, 44px under a coarse pointer), centred on the words and
// drawn by a transparent ::before so the line keeps its height. A link set
// inside running text keeps its line box: WCAG 2.5.8 exempts it, and a 44px
// band there would cover half of the lines above and below, links included.
const HIT_AREA = [
  "relative before:absolute before:left-1/2 before:top-1/2 before:-translate-x-1/2 before:-translate-y-1/2",
  "before:h-[var(--reddb-spatial-target-min)] before:w-full before:min-w-[var(--reddb-spatial-target-min)]",
  // Every `before:` utility draws the pseudo-element (Tailwind 4 gives each
  // `content: var(--tw-content)`); this one removes it from a link that sits
  // directly in a text block, which is running text. Only the direct parent
  // counts: a figcaption's action row or a card's title wrapper holds a link
  // that stands on its own. Written out whole: Tailwind only generates classes
  // it finds as literals.
  "[:is(p,dd,figcaption,blockquote)>&]:before:content-none",
].join(" ");

/**
 * Native-link appearance with a persistent non-colour affordance.
 *
 * A link is ink, not accent: foreground text carrying the underline, which
 * thickens on hover. The Brand red is reserved for the primary action — and in
 * the light scheme it is the same red as danger, so a red link would read as an
 * error (DESIGN.md, "Interactive states").
 */
export const link = tv({
  // The Spec owns the ink; the web keeps the underline, its hover weight, the
  // hit area and the focus ring.
  extend: linkSpec,
  base: [
    "underline decoration-current underline-offset-[var(--reddb-spatial-gap-sm)]",
    "hover:decoration-2",
    HIT_AREA,
    "focus-visible:rounded-sm focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
  ].join(" "),
}, typeRoleMerge);

export type LinkVariants = VariantProps<typeof link>;
