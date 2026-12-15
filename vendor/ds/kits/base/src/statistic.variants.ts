import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const statistic = tv({
  slots: {
    root: "min-w-0",
    detail: "grid gap-[var(--reddb-spatial-gap-sm)]",
    value: "font-code text-title font-medium numeric text-foreground",
    description: "text-body text-ink-muted",
  },
}, typeRoleMerge);

export type StatisticVariants = VariantProps<typeof statistic>;
