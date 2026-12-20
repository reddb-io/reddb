import type { CollectionStateContract } from "@reddb-io/design-system/base";
import type {
  TableActionItem,
  TableActionsReveal,
  TableBulkBarPosition,
  TableChange,
  TableColumn,
  TableDividers,
  TableFacet,
  TableFacetSelection,
  TableFilters,
  TableRow,
  TableRowKey,
  TableSelectionMode,
  TableSort,
  VirtualWindowOptions,
} from "../../table";
import type { DataTableSize } from "../../data-table.variants";
interface TableVirtualization extends Omit<VirtualWindowOptions, "scrollTop"> {
}
/** Portable Table properties shared by native adapters; its state follows the shared collection contract. */
export interface TableContract extends CollectionStateContract {
    /** Required visible name for the grid. */
    caption: string;
    /** Row and column border treatment (`"none"` negative-space lines, `"horizontal"` clean rows, or `"grid"`). Defaults to `"horizontal"`. */
    dividers?: TableDividers;
    /** Row height on the Density row roles: `"xs"` (row-xs) and `"sm"` (row-sm) for a dense table beside a list or inspector, `"md"` (the table row) or `"lg"` (control-2xl) for a roomy overview. Defaults to `"md"`. */
    size?: DataTableSize;
    /** Alternates the background of displayed body rows with a subtle tint. Defaults to false. */
    striped?: boolean;
    /** Shows a single clean global search field that filters across all visible columns. Defaults to false. */
    searchable?: boolean;
    /** Controlled global search query. Omitted, tracked locally when `searchable` is true. */
    searchQuery?: string;
    /** Placeholder shown in the global search field. Defaults to `"Search…"`. */
    searchPlaceholder?: string;
    /** Adds an animated expand/collapse chevron column that reveals `expandedRow` content below a row. Defaults to false. */
    expandable?: boolean;
    /** Controlled list of expanded row keys. Omitted, tracked locally when `expandable` is true. */
    expandedRows?: readonly TableRowKey[];
    /** Enables leading multi-row selection checkboxes and contextual bulk action bar. Defaults to `"none"`. */
    selectionMode?: TableSelectionMode;
    /** Controlled list of multi-selected row keys. Omitted, tracked locally when `selectionMode` is `"multi"`. */
    selectedRows?: readonly TableRowKey[];
    /** Controls when `rowActions` buttons appear (`"always"` or `"hover"` reveal on pointer/focus). Defaults to `"always"`. */
    actionsReveal?: TableActionsReveal;
    /** Accessible column heading for the trailing `rowActions` column. Defaults to `"Actions"`. */
    actionsLabel?: string;
    /** Placement for the multi-select bulk actions bar (`"inline"` above the table or `"floating"` dock at the bottom). Defaults to `"inline"`. */
    bulkBarPosition?: TableBulkBarPosition;
    /** Resolves a dedicated page URL for a row (renders a semantic anchor on the `primaryLink` column and supports Enter navigation). */
    rowHref?: (row: TableRow, key: TableRowKey) => string | undefined;
    /** Compact per-row `⋯` menu items (also triggered on row right-click). */
    rowMenuItems?: (row: TableRow, key: TableRowKey) => readonly TableActionItem[];
    /** Accessible label for the per-row `⋯` menu button. Defaults to `"Row actions"`. */
    rowMenuLabel?: string;
    /** Table-level actions consolidated inside a compact toolbar dropdown (`Actions ▾`). */
    tableActions?: readonly TableActionItem[];
    /** Label shown on the table-level actions dropdown trigger. Defaults to `"Actions"`. */
    tableActionsLabel?: string;
    /** Declarative faceted filters surfaced via a compact `+ Filter` popover and removable chips. */
    facets?: readonly TableFacet[];
    /** Controlled active facet values keyed by facet key. Omitted, tracked locally. */
    activeFacets?: TableFacetSelection;
    /** Optional column key to group displayed rows under collapsible section headers. */
    groupBy?: string | null;
    /** Optional summary label rendered on the right side of each collapsible group header. */
    groupSummary?: (groupValue: string, rows: readonly TableRow[]) => string;
    /**
         * Column definitions in display order: each names the row property it reads (`key`) and its
         * `header`, and can opt into sorting, filtering, editing, alignment or custom formatting.
         */
    columns: readonly TableColumn[];
    /** Column keys whose headers allow sorting. An explicit empty list disables all sort controls. */
    sortableFields?: readonly string[];
    /** Column keys with filter inputs. Overrides per-column filterable flags when supplied. */
    filterableFields?: readonly string[];
    /** Column keys to display first, followed by the remaining columns in declaration order. */
    columnOrder?: readonly string[];
    /**
         * The row objects to show, read by column `key`. The Table never mutates them: filtering,
         * sorting, paging and staged edits all work on copies.
         */
    rows: readonly TableRow[];
    /**
     * Stable row property or resolver. Falls back to the row's current data index.
     * Rows added to the page after it first loads rise in on the motion level's
     * settle spring, one stagger step apart; the key tells them from rows that stayed.
     */
    rowKey?: string | ((row: TableRow, index: number) => TableRowKey);
    /** Editing capability. Columns must also opt in with `editable: true`. */
    editable?: boolean | ((row: TableRow, column: TableColumn) => boolean);
    /** Optional controlled change-set. Without it, the component keeps a local staged set. */
    changes?: readonly TableChange[];
    /**
         * Active sort as `{ key, direction }`, or `null` for the rows' own order. Passing it (even
         * `null`) makes sorting caller-controlled; omitted, the Table keeps its own sort.
         */
    sort?: TableSort | null;
    /** Initial uncontrolled ordering by sortable local column key. Applied once at mount. */
    defaultSort?: TableSort;
    /**
         * Filter queries keyed by column `key` (or `filterField` in server mode); only `filterable` columns show a field. Passing it
         * makes filtering caller-controlled; omitted, the Table keeps its own.
         */
    filters?: TableFilters;
    /**
         * One-based current page, clamped to the available pages. Passing it makes paging
         * caller-controlled; omitted, the Table starts on page `1` and tracks it itself.
         */
    page?: number;
    /**
         * Rows per page; the pager appears only when the rows span more than one page. Defaults to
         * `25`.
         */
    pageSize?: number;
    /** Filtered server total. When supplied, rows is one ready-to-display page in server order. */
    totalRows?: number;
    /** Fixed-height row virtualization. Windowing is applied inside the current page. */
    virtualize?: TableVirtualization | false;
    /** Keep the caption for assistive technology while a surrounding heading names the grid visibly. */
    captionHidden?: boolean;
    /** Use quiet inset dividers and aligned headers inside a surrounding summary section. */
    summary?: boolean;
    /** Offer the column visibility picker. Defaults to true. */
    columnVisibility?: boolean;
    /** Plain text shown when no row survives filtering and no \`empty\` snippet is given. */
    emptyMessage?: string;
    /** Controlled selected row key. Rows become selectable when `onselect` is given. */
    selectedRow?: TableRowKey | null;
    /** Transient row highlight by rowKey, independent of selection and keyboard focus. */
    inspectedRow?: TableRowKey | null;
    /**
         * Extra classes, merged onto the outermost wrapper that holds the filter and column tools, the
         * scroll region and the pager.
         */
    containerClass?: string;
}
