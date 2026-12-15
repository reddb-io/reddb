import { tv, type VariantProps } from "@reddb-io/design-system/base/recipes";

/** One application filter offered by the single-active Filter surface. */
export interface FilterOption {
  /** Stable submitted value. */
  value: string;
  /** Visible option name. */
  label: string;
  /** Present but unavailable to pointer and keyboard selection. */
  disabled?: boolean;
}

/** Token-only arrangement around the canonical Base ToggleGroup. */
export const filter = tv({
  slots: {
    root: "min-w-0 w-full",
    // Filters are a chip row: Filter asks its ToggleGroup to wrap rather
    // than scroll options out of sight (ADR 0053).
    list: "gap-[var(--reddb-spatial-gap-sm)]",
  },
});

export type FilterVariants = VariantProps<typeof filter>;
