import { kbdSpec } from "./kbd.spec-recipe";
import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

// The Spec stands each size on its control step (3xs, 2xs, xs and sm) in caption type;
// the web keeps the cap's narrow inset, its minimum width and the tight leading.
const SIZE = {
  xs: "min-w-4 px-1 leading-tight",
  sm: "min-w-4.5 px-1 leading-tight",
  md: "min-w-5 px-1.5 leading-tight",
  lg: "min-w-6 px-2 leading-tight",
} as const;

/** Key-cap size pairs with caption type; `md` steps with Density through the xs control height. */
export const kbd = tv({
  extend: kbdSpec,
  base: "whitespace-nowrap",
  variants: { size: SIZE },
  defaultVariants: { size: "md" },
}, typeRoleMerge);

/** A multi-key chord; only the inter-cap gap routes through Density. */
export const kbdChord = tv({
  slots: {
    root: "inline-flex items-center gap-[var(--reddb-spatial-gap-sm)] whitespace-nowrap",
    separator: "text-ink-muted text-caption leading-tight",
  },
}, typeRoleMerge);

export type KbdVariants = VariantProps<typeof kbd>;
export type KbdSize = NonNullable<KbdVariants["size"]>;
export const KBD_SIZES = Object.keys(SIZE) as readonly KbdSize[];
