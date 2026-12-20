// Disclosure's token-only appearance seam; Collapsible owns expanded state.
import { disclosureSpec } from "./disclosure.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const disclosure = tv({
  // The Spec owns the frame, the trigger's row and the panel's inset, and the
  // quiet `flush` form: no frame, no inset, a row-height eyebrow header.
  extend: disclosureSpec,
  slots: {
    root: "min-w-0",
    // `group` is what the indicator's expanded-state rotation reads.
    trigger: "group",
    // The chevron is a glyph beside the trigger's label, so it follows the
    // label role through Button's pairing.
    indicator: "ml-auto inline-flex shrink-0 text-ink-muted transition-[transform,rotate] duration-[var(--reddb-motion-press-duration)] ease-[var(--reddb-easing-spring)] group-aria-expanded:rotate-180",
    content: "border-t border-muted transition-[opacity,translate] duration-[var(--reddb-motion-slide-duration)] ease-[var(--reddb-easing-emphasized)] starting:opacity-0 starting:-translate-y-1",
  },
  variants: {
    variant: {
      framed: {},
      // The header reads as a section eyebrow and the panel sits flush under it.
      flush: { trigger: "uppercase", content: "border-t-0" },
    },
  },
  defaultVariants: { variant: "framed" },
}, typeRoleMerge);

export type DisclosureVariants = VariantProps<typeof disclosure>;
export type DisclosureVariant = NonNullable<DisclosureVariants["variant"]>;
export const DISCLOSURE_VARIANTS = ["framed", "flush"] as const satisfies readonly DisclosureVariant[];
