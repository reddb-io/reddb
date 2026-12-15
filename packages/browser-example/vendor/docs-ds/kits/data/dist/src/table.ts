/** Pure data operations for the Data Kit Table. This module has no Svelte or DOM dependency. */

export type TableRow = Record<string, unknown>;
export type TableRowKey = string | number;
export type SortDirection = "ascending" | "descending";

export interface TableSort {
  key: string;
  direction: SortDirection;
}

/** Complete query emitted for each page, sort or filter interaction. Pages start at one. */
export interface TableQuery {
  page: number;
  pageSize: number;
  sort: TableSort | null;
  filters: TableFilters;
}

export type TableColumnAlign = "start" | "end";

/** Optional sticky edge pinning during horizontal scroll. */
export type TableColumnPin = "start" | "end";

/** Row and column border treatment (`"none"` negative-space lines, `"horizontal"` clean rows, or `"grid"`). */
export type TableDividers = "none" | "horizontal" | "grid";

/** Controls when per-row action buttons become visible (`"always"` or `"hover"` reveal). */
export type TableActionsReveal = "always" | "hover";

/** Multi-row checkbox selection mode (`"none"` or `"multi"`). */
export type TableSelectionMode = "none" | "multi";

/** Placement for the contextual multi-select bulk actions bar (`"inline"` above table or `"floating"` dock at bottom). */
export type TableBulkBarPosition = "inline" | "floating";

/** Action item used by table-level `Actions` dropdown and per-row compact `⋯` menus. */
export interface TableActionItem {
  readonly id: string;
  readonly label: string;
  /** Optional section heading used to visually group items with separators. */
  readonly section?: string;
  /** Optional right-aligned keyboard shortcut hint (e.g. `"C"`, `"⌘E"`). */
  readonly shortcut?: string;
  /** Semantic tone (`"danger"` renders destructive ink). */
  readonly tone?: "default" | "danger";
  /** Optional navigation URL; renders as a semantic anchor menuitem. */
  readonly href?: string;
  /** Optional link target when `href` is supplied. */
  readonly target?: string;
  /** Prevents activation when true. */
  readonly disabled?: boolean;
  /** Callback invoked on activation. */
  readonly onSelect?: () => void;
}

/** One selectable option inside a faceted filter. */
export interface TableFacetOption {
  readonly value: string;
  readonly label: string;
  /** Optional count badge; calculated from current rows when omitted. */
  readonly count?: number;
}

/** Declarative faceted filter exposed via the compact `+ Filter` popover and removable chips. */
export interface TableFacet {
  /** Column key (or custom id when `match` is supplied). */
  readonly key: string;
  /** Visible facet title (e.g. `"Status"`, `"Region"`). */
  readonly label: string;
  /** Available filter options. */
  readonly options: readonly TableFacetOption[];
  /** Custom row predicate; defaults to exact string match on `row[key]`. */
  readonly match?: (row: TableRow, selectedValues: readonly string[]) => boolean;
}

/** Active facet selections keyed by `TableFacet.key`. */
export type TableFacetSelection = Readonly<Record<string, readonly string[]>>;

/** Collapsible group bucket produced by `groupTableRows`. */
export interface TableRowGroup<Row extends TableRow = TableRow> {
  readonly key: string;
  readonly label: string;
  readonly rows: readonly Row[];
}

/** Context supplied to caller-owned `expandedRow` and `rowActions` renderers. */
export interface TableRowRenderContext<Row extends TableRow = TableRow> {
  readonly row: Row;
  readonly key: TableRowKey;
  readonly rowIndex: number;
  readonly expanded: boolean;
  readonly selected: boolean;
  /** Resolved detail-page URL from `rowHref`, when configured. */
  readonly href?: string;
}

/** Context supplied to caller-owned `bulkActions` bar when one or more rows are checked. */
export interface TableBulkActionsContext<Row extends TableRow = TableRow> {
  readonly selectedKeys: readonly TableRowKey[];
  readonly selectedRows: readonly Row[];
  readonly clear: () => void;
}

/** What a caller-owned `cell` snippet receives for one read-only body cell. */
export interface TableCellContext<Row extends TableRow = TableRow> {
  column: TableColumn<Row>;
  row: Row;
  /** The displayed value, staged changes included. */
  value: unknown;
  /** The column's formatted text for `value`. */
  text: string;
  /** Resolved detail-page URL from `rowHref`, when configured. */
  href?: string;
}

/** Read-only state supplied to caller-owned Table toolbar actions. */
export interface TableActionsContext {
  /** Locally, all matching rows across pages. In server mode, only the supplied page. Staged edits are supplied in changes. */
  rows: readonly TableRow[];
  /** Source rows on the current page, including virtualized rows outside the viewport. */
  pageRows: readonly TableRow[];
  /** Caller-controlled selection, or null when nothing is selected. */
  selectedRow: TableRowKey | null;
  /** Current immutable staged edits, for save or export actions. */
  changes: readonly TableChange[];
  /** Active column filters. */
  filters: TableFilters;
  /** Active sort, or null for source order. */
  sort: TableSort | null;
}

export interface TableColumn<Row extends TableRow = TableRow> {
  /** Stable property key used to read this column from a row. */
  key: keyof Row & string;
  /** Visible column heading. */
  header: string;
  /** Include this column in the sort cycle. */
  sortable?: boolean;
  /** Server sort field for this column. Defaults to key. */
  sortField?: string;
  /** Server filter field for this column. Defaults to key. */
  filterField?: string;
  /** Include a text field for this column in the filter row. */
  filterable?: boolean;
  /** Example query shown in this column's empty filter field. */
  filterPlaceholder?: string;
  /** Inline alignment. `end` also sets tabular numerals, for quantities that compare by column. */
  align?: TableColumnAlign;
  /** Marks this column as the row's primary link target when `rowHref` is provided. */
  primaryLink?: boolean;
  /** Pins this column to the start or end edge during horizontal scroll. */
  pin?: TableColumnPin;
  /** Allow this column to enter edit mode when the Table has editing capability. */
  editable?: boolean;
  /** Caller-owned comparison for values in this column. */
  compare?: (left: unknown, right: unknown, leftRow: Row, rightRow: Row) => number;
  /** Caller-owned filter predicate. The query has already been trimmed. */
  filter?: (value: unknown, query: string, row: Row) => boolean;
  /** Convert an editor's text back to the row's value type. */
  parse?: (input: string, previous: unknown, row: Row) => unknown;
  /** Format a value for read-only display and the initial editor text. */
  format?: (value: unknown, row: Row) => string;
}

/** Apply table-wide controls by local column key, leaving the source model untouched. */
export function configureTableColumns(
  columns: readonly TableColumn[],
  sortableFields?: readonly string[],
  filterableFields?: readonly string[],
  columnOrder?: readonly string[],
): readonly TableColumn[] {
  if (!sortableFields && !filterableFields && !columnOrder?.length) return columns;
  const sortable = sortableFields && new Set(sortableFields);
  const filterable = filterableFields && new Set(filterableFields);
  const result = columns.map(column => ({
    ...column,
    sortable: sortable?.has(column.key) ?? column.sortable,
    filterable: filterable?.has(column.key) ?? column.filterable,
  }));
  if (columnOrder?.length) {
    const ranks = new Map([...new Set(columnOrder)].map((key, rank) => [key, rank]));
    result.sort((a, b) => (ranks.get(a.key) ?? ranks.size) - (ranks.get(b.key) ?? ranks.size));
  }
  return result;
}

/** Resolve the field used in a local or server-side query. */
export function tableQueryField(column: TableColumn, operation: "sort" | "filter", remote: boolean): string {
  if (!remote) return column.key;
  const field = operation === "sort" ? column.sortField : column.filterField;
  return field ?? column.key;
}

/** Translate an uncontrolled initial sort from the local column key to the active query field. */
export function initialTableSort(columns: readonly TableColumn[], sort: TableSort | undefined, remote: boolean): TableSort | null {
  if (!sort) return null;
  const column = columns.find(column => column.key === sort.key && column.sortable);
  return column ? { key: tableQueryField(column, "sort", remote), direction: sort.direction } : null;
}

export type TableFilters = Readonly<Record<string, string | undefined>>;

export interface PaginationOptions {
  /** One-based requested page. Out-of-range values are clamped. */
  page: number;
  pageSize: number;
}

export interface PaginatedRows<Row> {
  rows: readonly Row[];
  page: number;
  pageSize: number;
  pageCount: number;
  total: number;
  /** Zero-based inclusive index in the unpaginated collection. */
  start: number;
  /** Zero-based exclusive index in the unpaginated collection. */
  end: number;
}

export interface VirtualWindowOptions {
  scrollTop: number;
  viewportHeight: number;
  rowHeight: number;
  overscan?: number;
}

export interface VirtualWindow<Row> {
  items: readonly Row[];
  /** Zero-based inclusive row index. */
  start: number;
  /** Zero-based exclusive row index. */
  end: number;
  offsetTop: number;
  offsetBottom: number;
  totalHeight: number;
}

export interface TableChange<Value = unknown> {
  rowKey: TableRowKey;
  columnKey: string;
  previous: Value;
  value: Value;
}

const collator = new Intl.Collator(undefined, { numeric: true, sensitivity: "base" });

function defaultCompare(left: unknown, right: unknown): number {
  if (Object.is(left, right)) return 0;
  if (left == null) return 1;
  if (right == null) return -1;
  if (typeof left === "number" && typeof right === "number") return left - right;
  if (left instanceof Date && right instanceof Date) return left.getTime() - right.getTime();
  return collator.compare(String(left), String(right));
}

/** Return a stably sorted copy. Missing columns or sort state leave the caller order intact. */
export function sortRows<Row extends TableRow>(
  rows: readonly Row[],
  columns: readonly TableColumn<Row>[],
  sort: TableSort | null | undefined,
): readonly Row[] {
  if (!sort) return [...rows];
  const column = columns.find((candidate) => candidate.key === sort.key);
  if (!column) return [...rows];
  const sign = sort.direction === "descending" ? -1 : 1;

  return rows
    .map((row, index) => ({ row, index }))
    .sort((left, right) => {
      const leftValue = left.row[column.key];
      const rightValue = right.row[column.key];
      if (leftValue == null || rightValue == null) {
        const compared = defaultCompare(leftValue, rightValue);
        return compared === 0 ? left.index - right.index : compared;
      }
      const compared = column.compare
        ? column.compare(leftValue, rightValue, left.row, right.row)
        : defaultCompare(leftValue, rightValue);
      return compared === 0 ? left.index - right.index : compared * sign;
    })
    .map(({ row }) => row);
}

/** Apply every non-empty column query with AND semantics without mutating rows. */
export function filterRows<Row extends TableRow>(
  rows: readonly Row[],
  columns: readonly TableColumn<Row>[],
  filters: TableFilters | null | undefined,
): readonly Row[] {
  if (!filters) return [...rows];
  const active = columns
    .map((column) => ({ column, query: filters[column.key]?.trim() ?? "" }))
    .filter(({ query }) => query.length > 0);
  if (active.length === 0) return [...rows];

  return rows.filter((row) =>
    active.every(({ column, query }) => {
      const value = row[column.key];
      if (column.filter) return column.filter(value, query, row);
      return String(value ?? "").toLocaleLowerCase().includes(query.toLocaleLowerCase());
    }),
  );
}

/** Slice a one-based page and report the clamped paging state. */
export function paginateRows<Row>(
  rows: readonly Row[],
  options: PaginationOptions,
  totalRows?: number,
): PaginatedRows<Row> {
  const pageSize = Math.max(1, Math.floor(options.pageSize) || 1);
  const count = totalRows ?? rows.length;
  const total = Number.isFinite(count) ? Math.max(0, Math.floor(count)) : 0;
  const pageCount = Math.max(1, Math.ceil(total / pageSize));
  const page = Math.min(pageCount, Math.max(1, Math.floor(options.page) || 1));
  const start = (page - 1) * pageSize;
  const end = Math.min(total, start + pageSize);
  return {
    rows: totalRows === undefined ? rows.slice(start, end) : rows,
    page, pageSize, pageCount, total, start, end,
  };
}

/** Compute an overscanned fixed-height window; the returned end is exclusive. */
export function virtualWindow<Row>(
  rows: readonly Row[],
  options: VirtualWindowOptions,
): VirtualWindow<Row> {
  const rowHeight = Math.max(1, options.rowHeight);
  const viewportHeight = Math.max(0, options.viewportHeight);
  const scrollTop = Math.max(0, options.scrollTop);
  const overscan = Math.max(0, Math.floor(options.overscan ?? 2));
  const visibleStart = Math.floor(scrollTop / rowHeight);
  const visibleEnd = Math.ceil((scrollTop + viewportHeight) / rowHeight);
  const start = Math.min(rows.length, Math.max(0, visibleStart - overscan));
  const end = Math.min(rows.length, Math.max(start, visibleEnd + overscan));

  return {
    items: rows.slice(start, end),
    start,
    end,
    offsetTop: start * rowHeight,
    offsetBottom: (rows.length - end) * rowHeight,
    totalHeight: rows.length * rowHeight,
  };
}

/**
 * Add or replace one cell change. Returning a value to its original state removes that cell
 * from the change-set; the original `previous` value survives repeated edits.
 */
export function stageChange<Value>(
  changes: readonly TableChange[],
  next: TableChange<Value>,
): readonly TableChange[] {
  const index = changes.findIndex(
    (change) => change.rowKey === next.rowKey && change.columnKey === next.columnKey,
  );
  const previous = index >= 0 ? changes[index]!.previous : next.previous;
  const withoutCell = changes.filter((_, candidate) => candidate !== index);
  if (Object.is(previous, next.value)) return withoutCell;
  const change: TableChange = { ...next, previous };
  return index < 0
    ? [...withoutCell, change]
    : [...withoutCell.slice(0, index), change, ...withoutCell.slice(index)];
}

/** Read a staged value when present, otherwise return the caller-owned row value. */
export function valueWithChanges(
  value: unknown,
  changes: readonly TableChange[],
  rowKey: TableRowKey,
  columnKey: string,
): unknown {
  const change = changes.find(
    (candidate) => candidate.rowKey === rowKey && candidate.columnKey === columnKey,
  );
  return change ? change.value : value;
}

/** Materialize a change-set into new objects, leaving untouched rows referentially intact. */
export function applyChanges<Row extends TableRow>(
  rows: readonly Row[],
  changes: readonly TableChange[],
  rowKey: (row: Row, index: number) => TableRowKey,
): readonly Row[] {
  if (changes.length === 0) return [...rows];
  return rows.map((row, index) => {
    const key = rowKey(row, index);
    const rowChanges = changes.filter((change) => change.rowKey === key);
    if (rowChanges.length === 0) return row;
    const copy = { ...row };
    for (const change of rowChanges) copy[change.columnKey as keyof Row] = change.value as Row[keyof Row];
    return copy;
  });
}

/** Apply active faceted filters with AND across facets and OR across options of the same facet. */
export function filterByFacets<Row extends TableRow>(
  rows: readonly Row[],
  facets: readonly TableFacet[] | undefined,
  selection: TableFacetSelection | undefined,
): readonly Row[] {
  if (!facets?.length || !selection) return rows;
  const active = facets
    .map((facet) => ({ facet, values: selection[facet.key] ?? [] }))
    .filter(({ values }) => values.length > 0);
  if (active.length === 0) return rows;
  return rows.filter((row) =>
    active.every(({ facet, values }) => {
      if (facet.match) return facet.match(row, values);
      return values.includes(String(row[facet.key] ?? ""));
    }),
  );
}

/** Group rows by a column key while preserving encounter order. */
export function groupTableRows<Row extends TableRow>(
  rows: readonly Row[],
  groupBy: string | null | undefined,
): readonly TableRowGroup<Row>[] {
  if (!groupBy) return [];
  const buckets = new Map<string, Row[]>();
  for (const row of rows) {
    const raw = row[groupBy];
    const key = raw == null || String(raw).trim() === "" ? "Other" : String(raw);
    const list = buckets.get(key);
    if (list) list.push(row);
    else buckets.set(key, [row]);
  }
  return [...buckets.entries()].map(([key, bucketRows]) => ({
    key,
    label: key,
    rows: bucketRows,
  }));
}

/** Serialize rows and visible columns to RFC 4180 CSV text. */
export function rowsToCsv<Row extends TableRow>(
  rows: readonly Row[],
  columns: readonly TableColumn<Row>[],
): string {
  const escape = (raw: string): string =>
    /[",\r\n]/.test(raw) ? `"${raw.replaceAll('"', '""')}"` : raw;
  const header = columns.map((c) => escape(c.header)).join(",");
  const body = rows.map((row) =>
    columns
      .map((col) => {
        const val = row[col.key];
        return escape(col.format ? col.format(val, row) : String(val ?? ""));
      })
      .join(","),
  );
  return [header, ...body].join("\n");
}

/** Serialize rows and visible columns to a GitHub-flavored Markdown table. */
export function rowsToMarkdown<Row extends TableRow>(
  rows: readonly Row[],
  columns: readonly TableColumn<Row>[],
): string {
  const cell = (raw: string): string => raw.replaceAll("|", "\\|").replaceAll("\n", " ");
  const header = `| ${columns.map((c) => cell(c.header)).join(" | ")} |`;
  const sep = `| ${columns.map((c) => (c.align === "end" ? "---:" : "---")).join(" | ")} |`;
  const body = rows.map(
    (row) =>
      `| ${columns
        .map((col) => {
          const val = row[col.key];
          return cell(col.format ? col.format(val, row) : String(val ?? ""));
        })
        .join(" | ")} |`,
  );
  return [header, sep, ...body].join("\n");
}
