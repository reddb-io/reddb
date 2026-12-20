import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

const SIZE = {
  // The 3xs control height: 16px at comfortable, as before, following the other stops.
  sm: "h-[var(--reddb-spatial-control-height-3xs)] min-w-4 px-1 text-caption leading-tight",
  // The xs control height: 20px at comfortable, as before, and it follows the
  // other Density stops like every sized part.
  md: "h-[var(--reddb-spatial-control-height-xs)] min-w-5 px-1.5 text-caption leading-tight",
} as const;

/** Key-cap size pairs with caption type; `md` steps with Density through the xs control height. */
export const kbd = tv({
  base: "inline-flex items-center justify-center rounded-sm border border-muted bg-transparent font-code text-foreground whitespace-nowrap",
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
