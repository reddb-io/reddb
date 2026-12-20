import { tv, type VariantProps } from "./tv";
import { typeRoleMerge } from "./type-roles";
import { DESCRIPTION_LIST_SPEC_SIZE_OPTIONS, descriptionListSpec } from "./description-list.spec-recipe";

const GAP = {
  sm: "gap-y-[var(--reddb-spatial-gap-md)]",
  md: "gap-y-[var(--reddb-spatial-inset-sm)]",
  lg: "gap-y-[var(--reddb-spatial-inset-md)]",
} as const;

// Each pair's row, its type roles and the size steps are the Spec's
// (description-list.spec.json). The web adds the container query: the list is
// a named size container, and each item sets its term beside its detail from
// the DS's `md` container step (28rem) — so a list in a narrow pane stacks
// even on a wide window.
export const descriptionList = tv(
  {
    extend: descriptionListSpec,
    slots: {
      root: "@container/description-list",
      item: "gap-x-[var(--reddb-spatial-gap-lg)] gap-y-[var(--reddb-spatial-gap-sm)] @md/description-list:grid-cols-[var(--reddb-composition-dl-cols,minmax(10rem,16rem)_minmax(0,1fr))]",
      term: "",
      detail:
        "m-0 wrap-break-word [text-align:var(--reddb-composition-dl-detail-align,start)]",
    },
    variants: {
      gap: {
        sm: {},
        md: {},
        lg: {},
      },
      dividers: {
        true: {
          root: "gap-y-0 divide-y divide-muted",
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
      // `xs` and `sm` rows are exactly their row role, so the gap tier does not pad or space them.
      { size: "xs", class: { root: "gap-y-0", item: "py-0" } },
      { size: "sm", class: { root: "gap-y-0", item: "py-0" } },
    ],
    defaultVariants: { gap: "md", dividers: true, size: "md" },
  },
  typeRoleMerge,
);

export type DescriptionListVariants = VariantProps<typeof descriptionList>;
export type DescriptionListGap = NonNullable<DescriptionListVariants["gap"]>;
export const DESCRIPTION_LIST_GAPS = Object.keys(GAP) as readonly DescriptionListGap[];

/** Every DescriptionList size, smallest first. */
export const DESCRIPTION_LIST_SIZES = DESCRIPTION_LIST_SPEC_SIZE_OPTIONS;
export type DescriptionListSize = (typeof DESCRIPTION_LIST_SIZES)[number];
