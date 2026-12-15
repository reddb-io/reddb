import { gridList, list, type GridListColumn, typeRoleMerge } from "@reddb-io/design-system/base/recipes";
import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

const ROOT = list({
  gap: "md",
  class: gridList({ columns: 2, class: "min-w-0" }),
});

export const productList = tv({
  slots: {
    root: ROOT,
    item: "min-w-0",
    card: "h-full min-w-0",
    media: "overflow-hidden rounded-md bg-muted",
    identity: "flex min-w-0 items-baseline justify-between gap-[var(--reddb-spatial-gap-md)]",
    // The product's name reads in the Theme's `heading` role, through the
    // Base Heading (ADR 0025).
    name: "min-w-0",
    price: "shrink-0 text-label text-foreground",
    description: "text-body text-ink-muted",
    actions: "flex flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)]",
    empty: "text-body text-ink-muted",
  },
  variants: {
    columns: {
      1: { root: gridList({ columns: 1 }) },
      2: { root: gridList({ columns: 2 }) },
      3: { root: gridList({ columns: 3 }) },
      4: { root: gridList({ columns: 4 }) },
    } satisfies Record<GridListColumn, { root: string }>,
  },
  defaultVariants: { columns: 2 },
}, typeRoleMerge);

export type ProductListVariants = VariantProps<typeof productList>;
