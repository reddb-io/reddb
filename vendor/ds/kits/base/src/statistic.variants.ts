import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

export const statistic = tv({
  slots: {
    // Label over value at every width: one column, so the DescriptionList's
    // container step never sets the label beside the reading, read from the start.
    root: "min-w-0 [--reddb-composition-dl-cols:minmax(0,1fr)] [--reddb-composition-dl-detail-align:start]",
    detail: "grid gap-[var(--reddb-spatial-gap-sm)]",
    value: "font-code text-title font-medium numeric text-foreground",
    description: "text-body text-ink-muted",
  },
}, typeRoleMerge);

export type StatisticVariants = VariantProps<typeof statistic>;
