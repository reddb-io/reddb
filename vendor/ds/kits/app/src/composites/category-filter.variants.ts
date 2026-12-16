import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";

/** One independently selectable category in a CategoryFilter. */
export interface CategoryFilterOption {
  /** Stable native form value. */
  value: string;
  /** Visible category name. */
  label: string;
  /** Matching results for this choice, including zero. Omit when unknown. */
  count?: number;
  /** Present but unavailable to pointer and keyboard selection. */
  disabled?: boolean;
}

/** Token-only arrangement around canonical Base Fieldset and Checkbox contracts. */
export const categoryFilter = tv({
  slots: {
    root: "min-w-0",
    list: "grid w-full gap-[var(--reddb-spatial-gap-sm)]",
    option: "min-w-0",
    row: "flex min-w-0 items-center gap-[var(--reddb-spatial-gap-sm)]",
    count: "numeric shrink-0 text-caption text-ink-muted",
    trigger: "group/facet flex w-full items-center gap-[var(--reddb-spatial-gap-sm)] rounded-sm px-[var(--reddb-spatial-gap-sm)] min-h-[max(var(--reddb-spatial-control-height-md),var(--reddb-spatial-target-min))] text-start text-caption font-bold",
    indicator: "ms-auto inline-flex shrink-0 text-ink-muted group-aria-expanded/facet:rotate-180",
  },
  variants: {
    grouped: {
      true: {
        trigger: "text-eyebrow uppercase text-ink-muted hover:text-foreground focus-visible:text-foreground",
        count: "ms-auto tracking-normal",
        indicator: "not-first:ms-[var(--reddb-spatial-gap-sm)]",
        list: "w-auto ms-[var(--reddb-spatial-gap-sm)] border-s border-muted ps-[var(--reddb-spatial-inset-sm)]",
      },
    },
    collapsible: {
      true: {
        root: "gap-0 border-t border-muted py-[var(--reddb-spatial-gap-sm)]",
        list: "gap-0 px-[var(--reddb-spatial-gap-sm)]",
        row: "min-h-[max(var(--reddb-spatial-control-height-sm),var(--reddb-spatial-target-min))]",
      },
    },
  },
}, typeRoleMerge);

export type CategoryFilterVariants = VariantProps<typeof categoryFilter>;
