import type { CollectionStateContract } from "@reddb-io/design-system/base";
import type { TableChange, TableColumn, TableFilters, TableRow, TableRowKey, TableSort, VirtualWindowOptions } from "../../table";
interface TableVirtualization extends Omit<VirtualWindowOptions, "scrollTop"> {
}
/** Portable Table properties shared by native adapters; its state follows the shared collection contract (ADR 0056). */
export interface TableContract extends CollectionStateContract {
    /** Required visible name for the grid. */
    caption: string;
    /** Alternates the background of displayed body rows. Defaults to false. */
    striped?: boolean;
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
    /** Stable row property or resolver. Falls back to the row's current data index. */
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
    /** Offer the column visibility picker. Defaults to true. */
    columnVisibility?: boolean;
    /** Plain text shown when no row survives filtering and no \`empty\` snippet is given. */
    emptyMessage?: string;
    /** Controlled selected row key. Rows become selectable when `onselect` is given. */
    selectedRow?: TableRowKey | null;
    /**
         * Extra classes, merged onto the outermost wrapper that holds the filter and column tools, the
         * scroll region and the pager.
         */
    containerClass?: string;
}
