import { tv, type VariantProps } from "tailwind-variants";
import { typeRoleMerge } from "./type-roles";

export const countdown = tv({
  slots: {
    root: "inline-flex items-baseline gap-[var(--reddb-spatial-gap-sm)] text-foreground",
    label: "text-body text-ink-muted",
    value: "font-mono text-title font-medium tabular-nums",
  },
}, typeRoleMerge);

export type CountdownVariants = VariantProps<typeof countdown>;
