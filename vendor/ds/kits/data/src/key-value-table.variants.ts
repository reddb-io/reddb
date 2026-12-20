import { input, tv, typeRoleMerge, type InputSize, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { keyValueTableSpec } from "./key-value-table.spec-recipe";

// The frame, the heading, the one-line rows in the label role and the Code
// role of a `mono` column are the Spec's (key-value-table.spec.json). The
// headings pass `mono: false` to their column slot, so they stay captions.
// The web adds the row rules, the name column's share, truncation, the inline
// fields and the muted look of a disabled row or table.
export const keyValueTable = tv({
  extend: keyValueTableSpec,
  slots: {
    // A disabled table mutes its copy; its controls take Button's disabled treatment.
    root: "data-[disabled]:text-ink-muted",
    header: "text-foreground data-[disabled]:text-ink-muted",
    // Each row is ruled from the one above; the first row under a heading kept
    // for assistive technology only draws none, as nothing is drawn above it.
    row: "border-t border-muted first:border-t-0 [[data-header-hidden]+&]:border-t-0 data-[enabled=false]:text-ink-muted",
    toggle: "flex w-[var(--reddb-spatial-icon-size-md)] shrink-0 items-center justify-center self-stretch",
    // The toggle cell is the mark's target: the full height of its row, so the
    // mark keeps Checkbox's icon-size-md box and the row its own height.
    target: "flex h-full w-full cursor-pointer items-center justify-center has-[:disabled]:cursor-not-allowed",
    check:
      "size-[var(--reddb-spatial-icon-size-md)] cursor-pointer rounded-sm border border-control-edge accent-[var(--reddb-color-primary)] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus disabled:cursor-not-allowed disabled:opacity-50",
    name: "w-[36%] min-w-0 shrink-0 truncate",
    // Its ink is the Spec's: muted while `mutedKeys` (the default), else the row's.
    value: "flex items-center gap-[var(--reddb-spatial-gap-sm)] truncate",
    text: "min-w-0 truncate",
    // Merged over Input's `filled` recipe (keyValueField): the Spec's resting
    // edge and fill (the table's divider over the raised surface), the subtle
    // control edge under the pointer, the row's ink, and the focus ring inside
    // the field, where the table's frame would clip it. The fill stops inside the
    // edge, so a translucent edge reads over the table, as the row rules do.
    field: "w-full min-w-0 bg-clip-padding text-inherit hover:border-control-edge-subtle focus-visible:-outline-offset-2",
    badge:
      "shrink-0 rounded-[var(--reddb-radius-sm)] bg-muted px-[var(--reddb-spatial-gap-sm)] text-caption font-sans text-ink-muted",
    action: "flex w-[var(--reddb-spatial-icon-size-md)] shrink-0 items-center justify-center",
    remove: "inline-flex size-[var(--reddb-spatial-icon-size-md)] items-center justify-center rounded-[var(--reddb-radius-sm)] text-ink-muted",
    add: "inline-flex items-center gap-[var(--reddb-spatial-gap-sm)] rounded-[var(--reddb-radius-sm)] px-[var(--reddb-spatial-gap-sm)] font-sans text-caption font-medium",
    empty: "font-sans text-caption text-ink-muted",
  },
}, typeRoleMerge);

export type KeyValueTableVariants = VariantProps<typeof keyValueTable>;

/** Every KeyValueTable size, smallest first. */
export const KEY_VALUE_TABLE_SIZES = ["xs", "sm", "md", "lg"] as const;

/**
 * Each table size's field: Input on the next control step under the row's own
 * height, the largest that stays under it at every Density, so the filled field
 * sits inside the row. The row is row-xs at `xs` (22px at Tiny, an xs field of
 * 20), a table row at `sm` (28, an md field of 24), control-xl at `md` (32, an lg
 * field of 28) and control-2xl at `lg` (36, an xl field of 32).
 */
export const KEY_VALUE_FIELD_SIZES = { xs: "xs", sm: "md", md: "lg", lg: "xl" } as const satisfies Record<
  NonNullable<KeyValueTableVariants["size"]>,
  InputSize
>;

/**
 * A name or value field: Input's quiet `filled` form at the table size's
 * field step, quieter still inside the table: it rests on the table's divider
 * edge over the raised surface and brings back the subtle control edge under
 * the pointer. `mono` sets the Code role's family, as the column does.
 */
export function keyValueField({ size, mono }: { size: keyof typeof KEY_VALUE_FIELD_SIZES; mono: boolean }): string {
  return input({ variant: "filled", size: KEY_VALUE_FIELD_SIZES[size], mono, class: keyValueTable().field() });
}
