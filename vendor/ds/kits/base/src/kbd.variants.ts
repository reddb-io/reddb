import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

const SIZE = {
  sm: "h-4 min-w-4 px-1 text-caption leading-tight",
  md: "h-5 min-w-5 px-1.5 text-caption leading-tight",
} as const;

/** Key-cap size follows its surrounding typography, not page Density. */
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
