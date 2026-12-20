/** One named value in a KeyValueTable. */
export interface KeyValueTableRow {
  /** Stable identity, kept while the row is edited, reordered or toggled. */
  id: string;
  /** The key, such as a header or parameter name. */
  name: string;
  /** The value. A long value is truncated and shown whole in its tooltip. */
  value: string;
  /** Whether the row takes part. `false` mutes it; the enable mark shows only when `toggleable`. */
  enabled?: boolean;
  /** A short note after the value, such as where the row came from. */
  badge?: string;
}

/** Row height relative to Density: `sm` is exactly one table row. */
export type KeyValueTableSize = "xs" | "sm" | "md" | "lg";

/** Portable KeyValueTable properties shared by native adapters. */
export interface KeyValueTableContract {
  /** Names the table for assistive technology. */
  label: string;
  /** The rows, in order. Bindable in Svelte; reported through the rows-change callback. */
  rows: readonly KeyValueTableRow[];
  /** Renders each name and value as a field, with a remove button per row and an add row. */
  editable?: boolean;
  /** Adds an enable mark before each row. */
  toggleable?: boolean;
  /** Disables the whole table: the enable marks, the fields, remove and add. Nothing in it reports a change. */
  disabled?: boolean;
  /** The name column's heading. Defaults to `"Name"`. */
  nameLabel?: string;
  /** The value column's heading. Defaults to `"Value"`. */
  valueLabel?: string;
  /** The add button's text when `editable`. Defaults to `"Add row"`. */
  addLabel?: string;
  /** Shown in place of rows when there are none and the table is read-only. Defaults to `"No entries"`. */
  emptyLabel?: string;
  /** Sets the value column in the Code role, for an inspector of headers, parameters or variables. */
  mono?: boolean;
  /** Sets the key column in the Code role as well. */
  monoKeys?: boolean;
  /**
   * Mutes the read-only key column, so the values lead, as an inspector reads
   * them. Defaults to `true`; `false` writes the keys in the row's ink.
   */
  mutedKeys?: boolean;
  /**
   * Keeps the column headings for assistive technology only. Defaults to `true`
   * when read-only, where the table's label or section names it and a key beside
   * its value needs no heading, and to `false` when `editable`, so each column of
   * fields keeps a visible label (a placeholder is gone once a row is filled).
   */
  headerHidden?: boolean;
  /**
   * Row height relative to Density: `xs` (the row-xs role, 22px at Tiny), `sm`
   * (one table row, 28), `md` (control-xl, 32) or `lg` (control-2xl, 36), each
   * taller than the last at every Density. Defaults to `xs` when read-only, a dense
   * inspector list, and to `sm` when `editable`, so each field keeps its table row.
   */
  size?: KeyValueTableSize;
}
