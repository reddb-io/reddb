import { tv, typeRoleMerge, type VariantProps } from "@reddb-io/design-system/base/recipes";
import { dataTableSpec } from "./data-table.spec-recipe";

// The frame, the heading band, the headings, the row rule and the cells, with
// their heights and insets per size, are the Spec's (data-table.spec.json). A
// cell's `height` is its floor, so wrapped text and controls still grow the row.
// The web adds the scroll behaviour, the table cell alignment and the open end of
// the last row, which the frame closes.
export const dataTable = tv({
  extend: dataTableSpec,
  slots: {
    frame: "min-h-0 max-w-full flex-1 bg-background [contain:inline-size] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus",
    head: "align-middle",
    row: "group/row transition-none last:border-b-0",
    cell: "align-middle",
  },
}, typeRoleMerge);

export type DataTableVariants = VariantProps<typeof dataTable>;
/** A DataTable row height: `xs` (row-xs), `sm` (row-sm), `md` (the table row, the default) or `lg` (control-2xl). */
export type DataTableSize = NonNullable<DataTableVariants["size"]>;
/** Every DataTable size, smallest first. */
export const DATA_TABLE_SIZES = ["xs", "sm", "md", "lg"] as const satisfies readonly DataTableSize[];
