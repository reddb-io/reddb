import type { TableColumn, TableRow, TableRowKey, TableSelectionMode } from "../../table";
import type { DataTableSize } from "../../data-table.variants";

/** A DataTable column with a minimum container tier. */
export interface SummaryColumn extends TableColumn {
  /** Omit for identity and the defining value. */
  priority?: "medium" | "wide";
}

/** A compact DataTable with adaptive column priorities and optional row selection for section summaries. */
export interface SummaryTableContract {
  /** Accessible name supplied by the surrounding section. */
  caption: string;
  /** Ordered summary columns. Columns without a priority always appear. */
  columns: readonly SummaryColumn[];
  /** Caller-owned summary records. */
  rows: readonly TableRow[];
  /** Stable ID field. */
  rowKey: string;
  /** Enable the DataTable checkbox column. */
  selectionMode?: TableSelectionMode;
  /** Controlled selection across display widths. */
  selectedRows?: readonly TableRowKey[];
  /** Row height, as DataTable's: `"xs"`, `"sm"`, `"md"` (the table row) or `"lg"`. Defaults to `"md"`. */
  size?: DataTableSize;
}
