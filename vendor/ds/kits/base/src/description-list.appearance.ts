import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";

const GAP = {
  sm: "gap-y-[var(--reddb-spatial-gap-md)]",
  md: "gap-y-[var(--reddb-spatial-inset-sm)]",
  lg: "gap-y-[var(--reddb-spatial-inset-md)]",
} as const;

// Container-first (ADR 0021): the list is a named size container, and each
// item sets its term beside its detail from the DS's `md` container step
// (28rem) — so a list in a narrow pane stacks even on a wide window.
// Terms step back in muted label ink so values read first in foreground ink.
export const descriptionList = tv(
  {
    slots: {
      root: "@container/description-list w-full grid",
      item: "grid items-baseline gap-x-[var(--reddb-spatial-gap-lg)] gap-y-[var(--reddb-spatial-gap-sm)] @md/description-list:grid-cols-[var(--reddb-composition-dl-cols,minmax(10rem,16rem)_minmax(0,1fr))]",
      term: "text-label text-ink-muted",
      detail:
        "m-0 wrap-break-word text-body text-foreground [text-align:var(--reddb-composition-dl-detail-align,start)]",
    },
    variants: {
      gap: {
        sm: {},
        md: {},
        lg: {},
      },
      dividers: {
        true: {
          root: "gap-y-0 divide-y divide-muted/60",
          item: "first:pt-0 last:pb-0",
        },
        false: {},
      },
    },
    compoundVariants: [
      { dividers: true, gap: "sm", class: { item: "py-[var(--reddb-spatial-gap-md)]" } },
      { dividers: true, gap: "md", class: { item: "py-[var(--reddb-spatial-inset-sm)]" } },
      { dividers: true, gap: "lg", class: { item: "py-[var(--reddb-spatial-inset-md)]" } },
      { dividers: false, gap: "sm", class: { root: GAP.sm } },
      { dividers: false, gap: "md", class: { root: GAP.md } },
      { dividers: false, gap: "lg", class: { root: GAP.lg } },
    ],
    defaultVariants: { gap: "md", dividers: true },
  },
  typeRoleMerge,
);

export type DescriptionListVariants = VariantProps<typeof descriptionList>;
export type DescriptionListGap = NonNullable<DescriptionListVariants["gap"]>;
export const DESCRIPTION_LIST_GAPS = Object.keys(GAP) as readonly DescriptionListGap[];
