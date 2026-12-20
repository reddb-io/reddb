<!-- The Data Kit's state-local rich grid; all row data and mutations remain caller-owned. -->
<script module lang="ts">
  export {
    applyChanges,
    initialTableSort,
    configureTableColumns,
    tableQueryField,
    filterByFacets,
    filterRows,
    groupTableRows,
    paginateRows,
    rowsToCsv,
    rowsToMarkdown,
    sortRows,
    stageChange,
    valueWithChanges,
    virtualWindow,
  } from "./table";
  export type {
    PaginatedRows,
    PaginationOptions,
    SortDirection,
    TableActionItem,
    TableActionsContext,
    TableActionsReveal,
    TableBulkActionsContext,
    TableBulkBarPosition,
    TableCellContext,
    TableChange,
    TableColumn,
    TableColumnAlign,
    TableColumnPin,
    TableDividers,
    TableFacet,
    TableFacetOption,
    TableFacetSelection,
    TableFilters,
    TableRow,
    TableRowGroup,
    TableRowKey,
    TableRowRenderContext,
    TableSelectionMode,
    TableQuery,
    TableSort,
    VirtualWindow,
    VirtualWindowOptions,
  } from "./table";
</script>

<script lang="ts">
 import type {TableContract} from "./core/contracts/table";
  import {
    Alert,
    Button,
    CONTROL_SIZE_CONTEXT,
    ControlGroup,
    Checkbox,
    ContentState,
    Input,
    LoadingIndicator,
    Pagination,
    collectionView,
    paginationWindow,
  } from "@reddb-io/design-system/base";
  import { createTableInspection, tableTabRow } from "./core/table-inspection";
  import { ARRIVAL_MEMORY_MS, ArrivalTracker } from "./core/arrivals";
  import { RECEIPT_MEMORY_MS, ReceiptTracker, receiptKey } from "./core/receipts";
  import { onDestroy, setContext, tick, untrack, type Snippet } from "svelte";
  import { scrollShadow } from "@reddb-io/design-system/base/recipes";
  import { Icon, quietControl } from "@reddb-io/design-system/base";
  // Row actions stay small. The toolbar provides its own standard group.
  setContext(CONTROL_SIZE_CONTEXT, "sm");
  import {
    dataTableClasses as appearance,
    dataTableAlignment,
    dataTableCellClass,
    dataTableHeadClass,
    dataTableLine,
    dataTableText,
    dataTableHeaderClass,
    dataTableRowClass,
    dataTableScrollClass,
    dataTableCaptionClass,
  } from "./table-appearance";
  import {
    initialTableSort,
    configureTableColumns,
    tableQueryField,
    filterByFacets,
    filterRows,
    groupTableRows,
    paginateRows,
    sortRows,
    stageChange,
    valueWithChanges,
    virtualWindow,
    type TableActionItem,
    type TableActionsContext,
    type TableBulkActionsContext,
    type TableCellContext,
    type TableChange,
    type TableColumn,
    type TableFacetSelection,
    type TableFilters,
    type TableRow,
    type TableRowKey,
    type TableRowRenderContext,
    type TableQuery,
    type TableSort,
    type VirtualWindowOptions,
  } from "./table";

  interface TableVirtualization extends Omit<VirtualWindowOptions, "scrollTop"> {}

  interface Props extends TableContract {
    /** Receives a complete immutable staged change-set after each edit. */
    onchangeschange?: (changes: readonly TableChange[]) => void;
    /** Reports the complete requested query, including configured API field names in server mode. */
    onquerychange?: (query: TableQuery) => void;
    /** Reports the sort order. */
    onsortchange?: (sort: TableSort | null) => void;
    /** Reports every column filter after one changes. */
    onfilterschange?: (filters: TableFilters) => void;
    /** Reports the page the reader moved to. */
    onpagechange?: (page: number) => void;
    /** Reports changes to the global search query when `searchable` is enabled. */
    onsearchchange?: (query: string) => void;
    /** Reports the updated list of expanded row keys when `expandable` is enabled. */
    onexpandedchange?: (keys: readonly TableRowKey[]) => void;
    /** Reports the updated list of checked row keys when `selectionMode` is `"multi"`. */
    onselectedrowschange?: (keys: readonly TableRowKey[]) => void;
    /** Reports changes to the active faceted filter selections. */
    onfacetschange?: (facets: TableFacetSelection) => void;
    /** Caller-owned buttons, links, menus or controls at the end of the toolbar; receives filtered rows, current page, selection and staged edits. Also renders when built-in filters and column visibility are absent. */
    actions?: Snippet<[TableActionsContext]>;
    /** Caller-owned rendering for read-only cells; editing keeps the Table's own editor. */
    cell?: Snippet<[TableCellContext]>;
    /** Caller-owned content for a grid with no rows after filtering. */
    empty?: Snippet;
    /** Caller-owned detail panel rendered smoothly below an expanded row. */
    expandedRow?: Snippet<[TableRowRenderContext]>;
    /** Caller-owned quick action buttons rendered at the trailing end of each row. */
    rowActions?: Snippet<[TableRowRenderContext]>;
    /** Caller-owned bulk action controls shown when one or more rows are checked in `"multi"` selection mode. */
    bulkActions?: Snippet<[TableBulkActionsContext]>;
    /**
     * Item activation: receives the row a
     * pointer or Enter/Space on a read-only cell activates.
     */
    onselect?: (key: TableRowKey, row: TableRow) => void;
    /** Reports the key under the pointer or keyboard focus, or null when inspection ends. */
    oninspectedrowchange?: (key: TableRowKey | null) => void;
    /** Called when the person retries after a failed load. */
    onretry?: () => void;
    /** Extra classes, merged onto the `table` element itself, inside its scroll region. */
    class?: string;
  }

  let {
    caption,
    columns: declaredColumns,
    sortableFields,
    filterableFields,
    columnOrder,
    rows,
    rowKey,
    editable = false,
    changes: controlledChanges,
    onchangeschange,
    sort: controlledSort,
    defaultSort,
    onsortchange,
    onquerychange,
    totalRows,
    filters: controlledFilters,
    onfilterschange,
    page: controlledPage,
    pageSize = 25,
    onpagechange,
    virtualize = false,
    captionHidden = false,
    summary = false,
    columnVisibility = true,
    actions,
    cell,
    empty,
    emptyMessage = "No rows",
    dividers = "horizontal",
    size = "md",
    striped = false,
    searchable = false,
    searchQuery: controlledSearch,
    searchPlaceholder = "Search…",
    onsearchchange,
    expandable = false,
    expandedRows: controlledExpanded,
    onexpandedchange,
    expandedRow,
    selectionMode = "none",
    selectedRows: controlledSelectedRows,
    onselectedrowschange,
    bulkActions,
    rowActions,
    actionsReveal = "always",
    actionsLabel = "Actions",
    bulkBarPosition = "inline",
    rowHref,
    rowMenuItems,
    rowMenuLabel = "Row actions",
    tableActions,
    tableActionsLabel = "Actions",
    facets,
    activeFacets: controlledFacets,
    onfacetschange,
    groupBy = null,
    groupSummary,
    selectedRow = null,
    inspectedRow = null,
    oninspectedrowchange,
    onselect,
    state: collectionState,
    errorMessage = "Could not load rows.",
    retryLabel = "Retry",
    loadingRows = 5,
    onretry,
    class: className = "",
    containerClass = "",
  }: Props = $props();

  function reportPage(page: number): void {
    onpagechange?.(page);
  }

  let localChanges = $state<readonly TableChange[]>([]);
  const columns = $derived(configureTableColumns(declaredColumns, sortableFields, filterableFields, columnOrder));
  let localSort = $state<TableSort | null>(untrack(() => initialTableSort(columns, defaultSort, totalRows !== undefined)));
  let localFilters = $state<Record<string, string | undefined>>({});
  let localSearch = $state("");
  let localExpanded = $state<readonly TableRowKey[]>([]);
  let localSelectedRows = $state<readonly TableRowKey[]>([]);
  let localFacets = $state<Record<string, readonly string[]>>({});
  let openToolbarMenu = $state<"facets" | "tableActions" | null>(null);
  let rowMenuState = $state<{ key: TableRowKey; row: TableRow; x: number; y: number } | null>(null);
  let collapsedGroups = $state<Record<string, boolean>>({});
  let rootEl = $state<HTMLDivElement>();
  let localPage = $state(1);
  let visibility = $state<Record<string, boolean>>({});
  let scrollTop = $state(0);
  // What a row actually renders at. Rows are sized by Density roles, so the
  // caller's `rowHeight` is only the first-paint estimate: the window and its
  // spacers follow the measured row, or they drift at every stop but one.
  let measuredRowHeight = $state<number>();
  let active = $state({ row: 0, column: 0 });
  let grid = $state<HTMLTableElement>();
  let editor = $state<HTMLInputElement>();
  let editing = $state<{
    rowKey: TableRowKey;
    columnKey: string;
    row: TableRow;
    rowPosition: number;
    columnPosition: number;
    previous: unknown;
    input: string;
  } | null>(null);

  const activeChanges = $derived(controlledChanges ?? localChanges);
  const activeSort = $derived(controlledSort === undefined ? localSort : controlledSort);
  const activeFilters = $derived(controlledFilters ?? localFilters);
  const activeSearch = $derived(controlledSearch ?? localSearch);
  const activeExpanded = $derived(controlledExpanded ?? localExpanded);
  const activeSelectedRows = $derived(controlledSelectedRows ?? localSelectedRows);
  const activeFacetSelection = $derived(controlledFacets ?? localFacets);
  const requestedPage = $derived(controlledPage ?? localPage);
  const visibleColumns = $derived(columns.filter((column) => visibility[column.key] !== false));
  const hasExpandCol = $derived(expandable || expandedRow !== undefined);
  const hasSelectCol = $derived(selectionMode === "multi");
  const hasActionsCol = $derived(rowActions !== undefined || rowMenuItems !== undefined);
  const primaryLinkKey = $derived(
    visibleColumns.find((col) => col.primaryLink)?.key ?? visibleColumns[0]?.key,
  );
  const totalColSpan = $derived(
    Math.max(1, visibleColumns.length + (hasExpandCol ? 1 : 0) + (hasSelectCol ? 1 : 0) + (hasActionsCol ? 1 : 0)),
  );
  const columnFilteredRows = $derived(totalRows === undefined ? filterRows(rows, columns, activeFilters) : rows);
  const facetFilteredRows = $derived(
    totalRows === undefined ? filterByFacets(columnFilteredRows, facets, activeFacetSelection) : columnFilteredRows,
  );
  const filteredRows = $derived.by(() => {
    const q = activeSearch.trim().toLowerCase();
    if (!q || totalRows !== undefined) return facetFilteredRows;
    return facetFilteredRows.filter((row) =>
      columns.some((col) => {
        const raw = row[col.key];
        const formatted = col.format ? col.format(raw, row) : String(raw ?? "");
        return formatted.toLowerCase().includes(q) || String(raw ?? "").toLowerCase().includes(q);
      }),
    );
  });
  const sortedRows = $derived(totalRows === undefined ? sortRows(filteredRows, columns, activeSort) : filteredRows);

  const activeFacetCount = $derived(
    Object.values(activeFacetSelection).reduce((sum, values) => sum + values.length, 0),
  );
  const activeFacetChips = $derived.by(() => {
    if (!facets?.length) return [] as Array<{ facetKey: string; facetLabel: string; value: string; label: string }>;
    const chips: Array<{ facetKey: string; facetLabel: string; value: string; label: string }> = [];
    for (const facet of facets) {
      const selected = activeFacetSelection[facet.key] ?? [];
      for (const value of selected) {
        const opt = facet.options.find((o) => o.value === value);
        chips.push({
          facetKey: facet.key,
          facetLabel: facet.label,
          value,
          label: opt?.label ?? value,
        });
      }
    }
    return chips;
  });

  function toggleFacetValue(facetKey: string, value: string): void {
    const current = activeFacetSelection[facetKey] ?? [];
    const nextValues = current.includes(value)
      ? current.filter((v) => v !== value)
      : [...current, value];
    const next: Record<string, readonly string[]> = { ...activeFacetSelection };
    if (nextValues.length === 0) delete next[facetKey];
    else next[facetKey] = nextValues;
    localFacets = next;
    localPage = 1;
    onfacetschange?.(next);
  }

  function clearAllFacets(): void {
    localFacets = {};
    localPage = 1;
    onfacetschange?.({});
  }

  function facetOptionCount(facetKey: string, value: string, explicit?: number): number {
    if (explicit !== undefined) return explicit;
    const facet = facets?.find((f) => f.key === facetKey);
    if (!facet) return 0;
    return columnFilteredRows.filter((row) =>
      facet.match ? facet.match(row, [value]) : String(row[facetKey] ?? "") === value,
    ).length;
  }

  function toggleGroupCollapsed(groupKey: string): void {
    collapsedGroups = { ...collapsedGroups, [groupKey]: !collapsedGroups[groupKey] };
  }

  function openRowMenuAt(key: TableRowKey, row: TableRow, x: number, y: number): void {
    if (!rowMenuItems) return;
    openToolbarMenu = null;
    const menuW = 220;
    const menuH = 260;
    const clampedX = typeof window !== "undefined" ? Math.min(window.innerWidth - menuW - 8, Math.max(8, x)) : x;
    const clampedY = typeof window !== "undefined" ? Math.min(window.innerHeight - menuH - 8, Math.max(8, y)) : y;
    rowMenuState = { key, row, x: clampedX, y: clampedY };
  }

  function openRowMenuFromTrigger(event: MouseEvent, key: TableRowKey, row: TableRow): void {
    event.stopPropagation();
    if (rowMenuState?.key === key) {
      rowMenuState = null;
      return;
    }
    const rect = (event.currentTarget as HTMLElement).getBoundingClientRect();
    const x = rect.right - 220;
    const y = typeof window !== "undefined" && rect.bottom + 260 > window.innerHeight ? rect.top - 240 : rect.bottom + 4;
    openRowMenuAt(key, row, x, y);
  }

  function activateActionItem(item: TableActionItem): void {
    if (item.disabled) return;
    openToolbarMenu = null;
    rowMenuState = null;
    item.onSelect?.();
  }

  function pinClass(column: TableColumn): string {
    if (column.pin === "start") return appearance.pinnedStart;
    if (column.pin === "end") return appearance.pinnedEnd;
    return "";
  }

  function setSearch(next: string): void {
    localSearch = next;
    localPage = 1;
    onsearchchange?.(next);
  }

  function isRowExpanded(key: TableRowKey): boolean {
    return activeExpanded.includes(key);
  }

  function toggleRowExpanded(key: TableRowKey): void {
    const next = activeExpanded.includes(key)
      ? activeExpanded.filter((k) => k !== key)
      : [...activeExpanded, key];
    localExpanded = next;
    onexpandedchange?.(next);
  }

  function isRowChecked(key: TableRowKey): boolean {
    return activeSelectedRows.includes(key);
  }

  function toggleRowChecked(key: TableRowKey): void {
    const next = activeSelectedRows.includes(key)
      ? activeSelectedRows.filter((k) => k !== key)
      : [...activeSelectedRows, key];
    localSelectedRows = next;
    onselectedrowschange?.(next);
  }

  function clearMultiSelection(): void {
    localSelectedRows = [];
    onselectedrowschange?.([]);
  }

  function toggleSelectAllPage(): void {
    const pageKeys = pagination.rows.map((r, i) => keyFor(r, pagination.start + i));
    const allChecked = pageKeys.length > 0 && pageKeys.every((k) => activeSelectedRows.includes(k));
    const next = allChecked
      ? activeSelectedRows.filter((k) => !pageKeys.includes(k))
      : [...new Set([...activeSelectedRows, ...pageKeys])];
    localSelectedRows = next;
    onselectedrowschange?.(next);
  }

  const pagination = $derived(paginateRows(sortedRows, { page: requestedPage, pageSize }, totalRows));
  const allPageChecked = $derived(
    hasSelectCol &&
      pagination.rows.length > 0 &&
      pagination.rows.every((r, i) => activeSelectedRows.includes(keyFor(r, pagination.start + i))),
  );
  const selectedRowObjects = $derived(
    hasSelectCol
      ? sortedRows.filter((r, i) => activeSelectedRows.includes(keyFor(r, i)))
      : [],
  );
  const windowed = $derived(
    virtualize
      ? virtualWindow(pagination.rows, {
          ...virtualize,
          rowHeight: measuredRowHeight ?? virtualize.rowHeight,
          scrollTop,
        })
      : {
          items: pagination.rows,
          start: 0,
          end: pagination.rows.length,
          offsetTop: 0,
          offsetBottom: 0,
          totalHeight: pagination.rows.length,
        },
  );

  // Rows that join the page after it first loads rise in on the settle spring,
  // one stagger step apart. A new page, sort order or filter keeps or replaces
  // rows rather than adding them; a virtualized row mounts in view or not at all.
  const arrivalTracker = new ArrivalTracker<TableRowKey>();
  let arriving = $state(new Map<TableRowKey, number>());
  $effect(() => {
    const keys = pagination.rows.map((row, i) => keyFor(row, pagination.start + i));
    const marked = untrack(() => arrivalTracker.update(keys, performance.now()));
    arriving = marked;
    if (!marked.size) return;
    const timer = setTimeout(() => (arriving = arrivalTracker.current(performance.now())), ARRIVAL_MEMORY_MS);
    return () => clearTimeout(timer);
  });

  // A cell that takes a new value shows a write receipt: the success wash, held,
  // then faded on the gentle spring; calm clears it at once. A first load, a new
  // row or a new column is not a write.
  const receiptTracker = new ReceiptTracker();
  let receipts = $state(new Map<string, "a" | "b">());
  $effect(() => {
    const cells: Array<[string, unknown]> = [];
    pagination.rows.forEach((row, i) => {
      const key = keyFor(row, pagination.start + i);
      for (const column of columns) cells.push([receiptKey(key, column.key), row[column.key]]);
    });
    const marked = untrack(() => receiptTracker.update(cells, performance.now()));
    receipts = marked;
    if (!marked.size) return;
    const timer = setTimeout(() => (receipts = receiptTracker.current(performance.now())), RECEIPT_MEMORY_MS);
    return () => clearTimeout(timer);
  });

  const renderedEntries = $derived.by(() => {
    if (!groupBy || virtualize) {
      return windowed.items.map((row, rowPosition) => ({
        kind: "row" as const,
        row,
        rowPosition,
      }));
    }
    const groups = groupTableRows(windowed.items, groupBy);
    const out: Array<
      | { kind: "group"; key: string; label: string; rows: readonly TableRow[]; collapsed: boolean }
      | { kind: "row"; row: TableRow; rowPosition: number }
    > = [];
    let pos = 0;
    for (const grp of groups) {
      const collapsed = Boolean(collapsedGroups[grp.key]);
      out.push({ kind: "group", key: grp.key, label: grp.label, rows: grp.rows, collapsed });
      for (const row of grp.rows) {
        if (!collapsed) out.push({ kind: "row", row, rowPosition: pos });
        pos += 1;
      }
    }
    return out;
  });

  $effect(() => {
    if (!openToolbarMenu && !rowMenuState) return;
    if (typeof window === "undefined") return;
    const onPointerDown = (event: MouseEvent) => {
      const target = event.target as Node | null;
      if (rootEl && target && rootEl.contains(target)) {
        const insidePopover = (target as HTMLElement).closest?.("[data-table-popover]");
        if (insidePopover) return;
      }
      openToolbarMenu = null;
      rowMenuState = null;
    };
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        openToolbarMenu = null;
        rowMenuState = null;
      }
    };
    window.addEventListener("mousedown", onPointerDown);
    window.addEventListener("keydown", onKeyDown);
    return () => {
      window.removeEventListener("mousedown", onPointerDown);
      window.removeEventListener("keydown", onKeyDown);
    };
  });

  function keyFor(row: TableRow, index: number): TableRowKey {
    if (typeof rowKey === "function") return rowKey(row, index);
    if (typeof rowKey === "string") {
      const value = row[rowKey];
      if (typeof value === "string" || typeof value === "number") return value;
    }
    return index;
  }

  // The toolbar, column headers and pager stay; only the body follows the
  // state.
  const view = $derived(collectionView(collectionState, rows.length));
  const refreshing = $derived(collectionState === "refreshing" && !view.placeholder);
  const filterableColumns = $derived(columns.filter((column) => column.filterable));
  const selectable = $derived(onselect !== undefined);
  const tabRow = $derived(tableTabRow(renderedEntries, active.row));
  const inspection = createTableInspection();
  $effect(() => {
    void renderedEntries;
    void view.placeholder;
    const table = grid, notify = oninspectedrowchange;
    untrack(() => inspection.reconcile(table, notify));
  });
  onDestroy(inspection.clear);

  function selectRow(row: TableRow, rowPosition: number): void {
    const key = keyFor(row, pagination.start + windowed.start + rowPosition);
    onselect?.(key, row);
  }

  function textFor(column: TableColumn, value: unknown, row: TableRow): string {
    return column.format ? column.format(value, row) : String(value ?? "");
  }

  function canEdit(row: TableRow, column: TableColumn): boolean {
    if (column.editable !== true) return false;
    return typeof editable === "function" ? editable(row, column) : editable;
  }

  function hasChange(rowKeyValue: TableRowKey, columnKey: string): boolean {
    return activeChanges.some(
      (change) => change.rowKey === rowKeyValue && change.columnKey === columnKey,
    );
  }

  function queryChanged(page: number, sort: TableSort | null, filters: TableFilters): void {
    onquerychange?.({ page, pageSize: pagination.pageSize, sort, filters });
  }
  function setFilters(columnKey: string, query: string): void {
    const next = { ...activeFilters, [columnKey]: query };
    localFilters = next;
    localPage = 1;
    onfilterschange?.(next);
    if (controlledPage !== undefined) reportPage(1);
    queryChanged(1, activeSort, next);
  }

  function toggleColumn(columnKey: string): void {
    visibility = { ...visibility, [columnKey]: visibility[columnKey] === false };
    active = { row: active.row, column: Math.min(active.column, visibleColumns.length - 1) };
  }

  function toggleSort(column: TableColumn): void {
    if (!column.sortable) return;
    const key = tableQueryField(column, "sort", totalRows !== undefined);
    let next: TableSort | null;
    if (activeSort?.key !== key) next = { key, direction: "ascending" };
    else if (activeSort.direction === "ascending") {
      next = { key, direction: "descending" };
    } else next = null;
    localSort = next;
    localPage = 1;
    onsortchange?.(next);
    if (controlledPage !== undefined) reportPage(1);
    queryChanged(1, next, activeFilters);
  }

  function sortValue(column: TableColumn): "ascending" | "descending" | "none" {
    return activeSort?.key === tableQueryField(column, "sort", totalRows !== undefined) ? activeSort.direction : "none";
  }

  function focusCell(row: number, column: number): void {
    const rowCount = windowed.items.length;
    if (rowCount === 0 || visibleColumns.length === 0) return;
    const next = {
      row: Math.min(rowCount - 1, Math.max(0, row)),
      column: Math.min(visibleColumns.length - 1, Math.max(0, column)),
    };
    active = next;
    grid
      ?.querySelector<HTMLElement>(
        `[data-cell-row="${next.row}"][data-cell-column="${next.column}"]`,
      )
      ?.focus();
  }

  function beginEdit(
    row: TableRow,
    rowPosition: number,
    column: TableColumn,
    columnPosition: number,
    value: unknown,
  ): void {
    if (!canEdit(row, column)) return;
    const dataIndex = pagination.start + windowed.start + rowPosition;
    editing = {
      rowKey: keyFor(row, dataIndex),
      columnKey: column.key,
      row,
      rowPosition,
      columnPosition,
      previous: row[column.key],
      input: textFor(column, value, row),
    };
    void tick().then(() => {
      editor?.focus();
      editor?.select();
    });
  }

  function finishEdit(commit: boolean, restoreFocus = true): void {
    if (!editing) return;
    const current = editing;
    if (commit) {
      const column = columns.find((candidate) => candidate.key === current.columnKey)!;
      let value: unknown = current.input;
      if (column.parse) value = column.parse(current.input, current.previous, current.row);
      else if (typeof current.previous === "number" && current.input.trim() !== "") {
        const numeric = Number(current.input);
        if (Number.isFinite(numeric)) value = numeric;
      }
      const next = stageChange(activeChanges, {
        rowKey: current.rowKey,
        columnKey: current.columnKey,
        previous: current.previous,
        value,
      });
      localChanges = next;
      onchangeschange?.(next);
    }
    editing = null;
    if (restoreFocus) focusCell(current.rowPosition, current.columnPosition);
  }

  function handleCellKeydown(
    event: KeyboardEvent,
    row: TableRow,
    rowPosition: number,
    column: TableColumn,
    columnPosition: number,
    value: unknown,
  ): void {
    if (event.target !== event.currentTarget) return;
    let destination: { row: number; column: number } | undefined;
    if (event.key === "ArrowRight") destination = { row: rowPosition, column: columnPosition + 1 };
    else if (event.key === "ArrowLeft") destination = { row: rowPosition, column: columnPosition - 1 };
    else if (event.key === "ArrowDown") destination = { row: rowPosition + 1, column: columnPosition };
    else if (event.key === "ArrowUp") destination = { row: rowPosition - 1, column: columnPosition };
    else if (event.key === "Home") destination = { row: rowPosition, column: 0 };
    else if (event.key === "End") {
      destination = { row: rowPosition, column: visibleColumns.length - 1 };
    } else if (event.key === "Enter" || event.key === "F2") {
      if (canEdit(row, column)) {
        event.preventDefault();
        beginEdit(row, rowPosition, column, columnPosition, value);
      } else if (event.key === "Enter") {
        const key = keyFor(row, pagination.start + windowed.start + rowPosition);
        const href = rowHref?.(row, key);
        if (href && typeof window !== "undefined") {
          event.preventDefault();
          window.location.assign(href);
        } else if (selectable) {
          event.preventDefault();
          selectRow(row, rowPosition);
        }
      }
      return;
    } else if (event.key === " " && selectable && !canEdit(row, column)) {
      event.preventDefault();
      selectRow(row, rowPosition);
      return;
    } else if ((event.key === "x" || event.key === "X") && hasSelectCol) {
      event.preventDefault();
      const key = keyFor(row, pagination.start + windowed.start + rowPosition);
      toggleRowChecked(key);
      return;
    } else if ((event.key === "e" || event.key === "E") && hasExpandCol) {
      event.preventDefault();
      const key = keyFor(row, pagination.start + windowed.start + rowPosition);
      toggleRowExpanded(key);
      return;
    } else if (event.key === "Escape" && activeSelectedRows.length > 0) {
      event.preventDefault();
      clearMultiSelection();
      return;
    }
    if (destination) {
      event.preventDefault();
      focusCell(destination.row, destination.column);
    }
  }

  function handleEditorKeydown(event: KeyboardEvent): void {
    if (event.key === "Enter") {
      event.preventDefault();
      finishEdit(true);
    } else if (event.key === "Escape") {
      event.preventDefault();
      finishEdit(false);
    }
  }


  $effect(() => {
    // Re-run as the window moves: the row observed last may have left the DOM.
    void windowed.start;
    if (!virtualize || !grid || typeof ResizeObserver === "undefined") return;
    const row = grid.querySelector<HTMLTableRowElement>("[data-table-row]");
    if (!row) return;
    const measure = () => {
      const height = row.getBoundingClientRect().height;
      if (height > 0) measuredRowHeight = height;
    };
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(row);
    return () => observer.disconnect();
  });

  function goToPage(page: number): void {
    const next = Math.min(pagination.pageCount, Math.max(1, page));
    localPage = next;
    active = { row: 0, column: 0 };
    reportPage(next);
    queryChanged(next, activeSort, activeFilters);
  }
</script>

<div
  bind:this={rootEl}
  data-data-table
  data-dividers={dividers}
  data-size={size}
  data-state={collectionState ?? "ready"}
  aria-busy={view.busy ? "true" : undefined}
  class={`${appearance.root} ${containerClass}`.trim()}
>
  {#if searchable || Boolean(facets?.length) || filterableColumns.length > 0 || columnVisibility || Boolean(tableActions?.length) || actions || refreshing}
  <ControlGroup size="md" label={`${caption} tools`} class={appearance.tools} data-table-tools>
    {#if searchable}
      <div class="min-w-44 flex-1 max-w-xs">
        <Input
          type="search"
          data-table-search
          aria-label={`Search ${caption}`}
          placeholder={searchPlaceholder}
          value={activeSearch}
          oninput={(event) => setSearch(event.currentTarget.value)}
        />
      </div>
    {/if}

    {#if facets?.length}
      <div class="relative" data-table-popover>
        <button
          type="button"
          data-table-facets-trigger
          aria-haspopup="dialog"
          aria-expanded={openToolbarMenu === "facets"}
          onclick={() => (openToolbarMenu = openToolbarMenu === "facets" ? null : "facets")}
          class={quietControl({
            ink: activeFacetCount > 0 ? "foreground" : "muted",
            class: appearance.toolButton,
          })}
        >
          <span>+ Filter</span>
          {#if activeFacetCount > 0}
            <span class="rounded-sm bg-elevation-raised-surface px-1.5 py-0.5 font-code text-caption numeric text-foreground">
              {activeFacetCount}
            </span>
          {/if}
        </button>
        {#if openToolbarMenu === "facets"}
          <div
            role="dialog"
            aria-label={`Filter ${caption}`}
            data-table-facets-popover
            class={`${appearance.popover} start-0 min-w-64`}
          >
            <div class="flex items-center justify-between border-b border-muted px-2 pb-1.5 mb-1">
              <span class="text-caption font-medium text-ink-muted">Filters</span>
              {#if activeFacetCount > 0}
                <button
                  type="button"
                  onclick={clearAllFacets}
                  class={quietControl({ ink: "muted", class: "rounded-sm px-1.5 py-0.5 font-code text-caption" })}
                >
                  Reset
                </button>
              {/if}
            </div>
            <div class="flex max-h-72 flex-col gap-[var(--reddb-spatial-gap-md)] overflow-y-auto p-1">
              {#each facets as facet (facet.key)}
                <div class="flex flex-col gap-0.5">
                  <span class="px-1.5 py-0.5 text-caption font-medium uppercase tracking-wide text-ink-muted">
                    {facet.label}
                  </span>
                  {#each facet.options as opt (opt.value)}
                    {@const checked = (activeFacetSelection[facet.key] ?? []).includes(opt.value)}
                    {@const count = facetOptionCount(facet.key, opt.value, opt.count)}
                    <button
                      type="button"
                      role="menuitemcheckbox"
                      aria-checked={checked}
                      data-table-facet-option={`${facet.key}:${opt.value}`}
                      onclick={() => toggleFacetValue(facet.key, opt.value)}
                      class={quietControl({
                        ink: checked ? "foreground" : "muted",
                        selected: checked,
                        class: "flex w-full items-center justify-between gap-[var(--reddb-spatial-gap-md)] rounded-sm px-2 py-1 text-left text-caption",
                      })}
                    >
                      <span class="flex items-center gap-[var(--reddb-spatial-gap-md)]">
                        <span
                          aria-hidden="true"
                          class={`inline-flex size-3.5 items-center justify-center rounded-sm border text-caption leading-tight ${checked ? "border-primary bg-primary text-on-primary" : "border-control-edge"}`}
                        >{#if checked}<Icon icon="check" size="xs" />{/if}</span>
                        <span>{opt.label}</span>
                      </span>
                      <span class="font-code text-caption numeric text-ink-muted">{count}</span>
                    </button>
                  {/each}
                </div>
              {/each}
            </div>
          </div>
        {/if}
      </div>
    {/if}

    {#each filterableColumns as column (column.key)}
      <label class="grid gap-[var(--reddb-spatial-gap-sm)] text-label">
        <span>Filter {column.header}</span>
        <Input
          type="search"
          aria-label={`Filter ${column.header}`}
          placeholder={column.filterPlaceholder}
          value={activeFilters[tableQueryField(column, "filter", totalRows !== undefined)] ?? ""}
          oninput={(event) => setFilters(tableQueryField(column, "filter", totalRows !== undefined), event.currentTarget.value)}
        />
      </label>
    {/each}

    {#if columnVisibility}
    <details class="relative text-body [&:not([open])>fieldset]:hidden" data-column-visibility>
      <!-- A <summary> must be the disclosure's own element, so it wears the
           secondary Button's geometry rather than wrapping a Button. -->
      <summary
        class={appearance.columnsTrigger}
      >Column visibility</summary>
      <fieldset
        class="absolute end-0 z-[var(--reddb-layer-raised)] grid min-w-max gap-[var(--reddb-spatial-gap-sm)] rounded-md border border-elevation-overlay-border bg-elevation-overlay-surface p-[var(--reddb-spatial-inset-sm)] text-elevation-overlay-foreground shadow-elevation-overlay"
      >
        <legend class="sr-only">Visible columns</legend>
        {#each columns as column (column.key)}
          <Checkbox
            label={column.header}
            aria-label={`Show ${column.header} column`}
            checked={visibility[column.key] !== false}
            disabled={visibility[column.key] !== false && visibleColumns.length === 1}
            oncheckedchange={() => toggleColumn(column.key)}
          />
        {/each}
      </fieldset>
    </details>
    {/if}

    {#if tableActions?.length}
      <div class="relative" data-table-popover>
        <button
          type="button"
          data-table-actions-dropdown
          aria-haspopup="menu"
          aria-expanded={openToolbarMenu === "tableActions"}
          onclick={() => (openToolbarMenu = openToolbarMenu === "tableActions" ? null : "tableActions")}
          class={quietControl({
            ink: "foreground",
            class: appearance.toolButton,
          })}
        >
          <span>{tableActionsLabel}</span>
          <span aria-hidden="true" class="inline-flex text-ink-muted [--reddb-glyph-size:var(--reddb-type-label-glyph-size)]"><Icon icon="chevron-down" size="text" /></span>
        </button>
        {#if openToolbarMenu === "tableActions"}
          <div
            role="menu"
            aria-label={`${caption} ${tableActionsLabel}`}
            data-table-actions-menu
            class={`${appearance.popover} end-0`}
          >
            {#each tableActions as item, idx (item.id)}
              {@const prevSection = idx > 0 ? tableActions[idx - 1]?.section : undefined}
              {#if item.section && item.section !== prevSection}
                {#if idx > 0}
                  <div role="separator" class="my-1 border-t border-muted"></div>
                {/if}
                <div class="px-2 py-1 text-caption font-medium uppercase tracking-wide text-ink-muted">
                  {item.section}
                </div>
              {/if}
              {#if item.href}
                <a
                  role="menuitem"
                  href={item.href}
                  target={item.target}
                  onclick={() => activateActionItem(item)}
                  class={quietControl({
                    ink: item.tone === "danger" ? "inherit" : "foreground",
                    class: `flex w-full items-center justify-between gap-[var(--reddb-spatial-gap-lg)] rounded-sm px-2 py-1.5 text-caption no-underline ${item.tone === "danger" ? "text-feedback-danger-foreground" : ""}`,
                  })}
                >
                  <span>{item.label}</span>
                  {#if item.shortcut}<span class="font-code text-caption text-ink-muted">{item.shortcut}</span>{/if}
                </a>
              {:else}
                <button
                  type="button"
                  role="menuitem"
                  disabled={item.disabled}
                  onclick={() => activateActionItem(item)}
                  class={quietControl({
                    ink: item.tone === "danger" ? "inherit" : "foreground",
                    class: `flex w-full items-center justify-between gap-[var(--reddb-spatial-gap-lg)] rounded-sm px-2 py-1.5 text-left text-caption ${item.tone === "danger" ? "text-feedback-danger-foreground" : ""}`,
                  })}
                >
                  <span>{item.label}</span>
                  {#if item.shortcut}<span class="font-code text-caption text-ink-muted">{item.shortcut}</span>{/if}
                </button>
              {/if}
            {/each}
          </div>
        {/if}
      </div>
    {/if}

    {#if actions}
      <div data-table-actions role="group" aria-label={`${caption} actions`} class="ms-auto flex min-w-0 flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)]">
        {@render actions({ rows: sortedRows, pageRows: pagination.rows, selectedRow, changes: activeChanges, filters: activeFilters, sort: activeSort })}
      </div>
    {/if}
    {#if refreshing}<LoadingIndicator size="sm" label="Refreshing" class={actions ? "" : "ms-auto"} />{/if}
  </ControlGroup>
  {/if}

  {#if activeFacetChips.length > 0}
    <div data-table-facet-chips class="flex flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)]">
      {#each activeFacetChips as chip (`${chip.facetKey}:${chip.value}`)}
        <span class={appearance.facetChip}>
          <span class="text-ink-muted">{chip.facetLabel}:</span>
          <span class="font-medium text-foreground">{chip.label}</span>
          <button
            type="button"
            aria-label={`Remove ${chip.facetLabel} ${chip.label} filter`}
            onclick={() => toggleFacetValue(chip.facetKey, chip.value)}
            class={quietControl({ ink: "muted", class: "rounded-sm px-1 text-caption leading-tight" })}
          >×</button>
        </span>
      {/each}
      <button
        type="button"
        data-table-facets-reset
        onclick={clearAllFacets}
        class={quietControl({ ink: "muted", class: "rounded-sm px-2 py-0.5 font-code text-caption" })}
      >
        Reset filters
      </button>
    </div>
  {/if}

  {#if hasSelectCol && activeSelectedRows.length > 0}
    <div
      data-table-bulk-bar
      data-position={bulkBarPosition}
      role="region"
      aria-label={`${activeSelectedRows.length} rows selected`}
      class={bulkBarPosition === "floating" ? appearance.bulkBarFloating : appearance.bulkBar}
    >
      <div class="flex items-center gap-[var(--reddb-spatial-gap-md)]">
        <span class="font-code font-medium numeric text-foreground">
          {activeSelectedRows.length} selected
        </span>
        {#if bulkActions}
          <div class="flex flex-wrap items-center gap-[var(--reddb-spatial-gap-sm)]">
            {@render bulkActions({
              selectedKeys: activeSelectedRows,
              selectedRows: selectedRowObjects,
              clear: clearMultiSelection,
            })}
          </div>
        {/if}
      </div>
      <button
        type="button"
        data-table-bulk-clear
        onclick={clearMultiSelection}
        class={quietControl({ ink: "muted", class: "rounded-sm px-2 py-0.5 font-code text-caption" })}
      >
        {bulkBarPosition === "floating" ? "Esc · Clear" : "Clear"}
      </button>
    </div>
  {/if}

  {#if view.stale}<Alert tone="danger">{errorMessage}{#if onretry} <Button size="sm" variant="secondary" onclick={onretry}>{retryLabel}</Button>{/if}</Alert>{/if}

  <!-- svelte-ignore a11y_no_noninteractive_tabindex (the named overflow region must be keyboard-scrollable) -->
  <div
    data-table-scroll
    data-row-height={virtualize ? measuredRowHeight : undefined}
    role="region"
    aria-label={`${caption} data`}
    tabindex="0"
    class={dataTableScrollClass(dividers, Boolean(virtualize), summary)}
    style:max-height={virtualize ? `${virtualize.viewportHeight}px` : undefined}
    onscroll={(event) => (scrollTop = event.currentTarget.scrollTop)}
    {@attach scrollShadow}
  >
    <table
      bind:this={grid}
      role="grid"
      aria-rowcount={pagination.total + 1}
      aria-colcount={totalColSpan}
      class={`w-full text-left text-body ${dividers === "none" ? "border-separate border-spacing-y-0.5" : "border-collapse"} ${className}`.trim()}
      data-table
      data-dividers={dividers}
      data-size={size}
    >
      <caption
        class={dataTableCaptionClass(captionHidden)}
      >{caption}</caption>
      <thead class={dataTableHeaderClass(dividers, summary, size)}>
        <tr>
          {#if hasSelectCol}
            <th scope="col" class={dataTableHeadClass(dividers, size, "w-10 px-[var(--reddb-spatial-inset-sm)]")}>
              <input
                type="checkbox"
                data-table-select-all
                aria-label="Select all rows on page"
                checked={allPageChecked}
                onchange={toggleSelectAllPage}
                class="size-4 cursor-pointer rounded-sm border border-control-edge accent-[var(--reddb-color-primary)] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus"
              />
            </th>
          {/if}
          {#if hasExpandCol}
            <th scope="col" class={dataTableHeadClass(dividers, size, "w-9 px-[var(--reddb-spatial-gap-sm)]")}>
              <span class="sr-only">Expand row</span>
            </th>
          {/if}
          {#each visibleColumns as column (column.key)}
            <th
              scope="col"
              aria-sort={sortValue(column)}
              data-align={column.align ?? "start"}
              class={dataTableHeadClass(summary ? "horizontal" : dividers, size, `${summary ? appearance.summaryHead : ""} ${dataTableAlignment(column.align)} ${pinClass(column)}`)}
            >
              {#if column.sortable}
                <span class={column.align === "end" ? "" : dataTableLine}><button
                  type="button"
                  class={quietControl({
                    ink: "inherit",
                    class: appearance.sort,
                  })}
                  onclick={() => toggleSort(column)}
                ><span class={column.align === "end" ? "" : dataTableText()} title={column.align === "end" ? undefined : column.header}>{column.header}</span>{#if activeSort?.key === tableQueryField(column, "sort", totalRows !== undefined)}<svg
                    aria-hidden="true"
                    viewBox="0 0 12 12"
                    class="size-3 shrink-0 text-foreground"
                    fill="none"
                    stroke="currentColor"
                    stroke-width="1.6"
                    stroke-linecap="round"
                    stroke-linejoin="round"
                  >{#if activeSort.direction === "ascending"}<path d="M6 9.5V2.5M3 5.5L6 2.5L9 5.5" />{:else}<path d="M6 2.5V9.5M3 6.5L6 9.5L9 6.5" />{/if}</svg>{/if}</button></span>
              {:else if column.align === "end"}
                {column.header}
              {:else}
                <span class={dataTableLine}><span class={dataTableText()} title={column.header}>{column.header}</span></span>
              {/if}
            </th>
          {/each}
          {#if hasActionsCol}
            <th scope="col" class={dataTableHeadClass(dividers, size, "text-end")}>
              <span class="sr-only">{actionsLabel}</span>
            </th>
          {/if}
        </tr>
      </thead>
      <tbody>
        {#if windowed.offsetTop > 0}
          <tr aria-hidden="true">
            <td colspan={totalColSpan} style:height={`${windowed.offsetTop}px`}></td>
          </tr>
        {/if}
        {#if view.placeholder === "loading" || view.placeholder === "error"}
          <tr>
            <td colspan={totalColSpan} data-table-state class="p-[var(--reddb-spatial-inset-sm)]">
              <ContentState
                state={view.placeholder}
                label={caption}
                {errorMessage}
                {retryLabel}
                {onretry}
                shape="table"
                rows={loadingRows}
                columns={Math.min(12, Math.max(1, visibleColumns.length))}
              ><span></span></ContentState>
            </td>
          </tr>
        {:else}
        {#each renderedEntries as entry (entry.kind === "group" ? `group:${entry.key}` : `row:${keyFor(entry.row, pagination.start + windowed.start + entry.rowPosition)}`)}
          {#if entry.kind === "group"}
            <tr data-table-group-row={entry.key} class={appearance.groupRow}>
              <td colspan={totalColSpan} class="px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-gap-sm)]">
                <button
                  type="button"
                  aria-expanded={!entry.collapsed}
                  onclick={() => toggleGroupCollapsed(entry.key)}
                  class={quietControl({
                    ink: "foreground",
                    class: "flex w-full items-center justify-between gap-[var(--reddb-spatial-gap-md)] rounded-sm px-1 py-0.5 text-left text-caption font-medium",
                  })}
                >
                  <span class="flex items-center gap-[var(--reddb-spatial-gap-sm)]">
                    <span
                      aria-hidden="true"
                      class={`inline-block font-code transition-transform duration-[var(--reddb-motion-press-duration)] ${entry.collapsed ? "" : "rotate-90"}`}
                    >›</span>
                    <span>{entry.label}</span>
                    <span class="rounded-sm bg-elevation-raised-surface px-1.5 py-0.5 font-code text-caption numeric text-ink-muted">
                      {entry.rows.length}
                    </span>
                  </span>
                  {#if groupSummary}
                    <span class="font-code text-caption numeric text-ink-muted">
                      {groupSummary(entry.key, entry.rows)}
                    </span>
                  {/if}
                </button>
              </td>
            </tr>
          {:else}
          {@const row = entry.row}
          {@const rowPosition = entry.rowPosition}
          {@const dataIndex = pagination.start + windowed.start + rowPosition}
          {@const rowKeyValue = keyFor(row, dataIndex)}
          {@const rowSelected = (selectable && selectedRow !== null && selectedRow === rowKeyValue) || (hasSelectCol && isRowChecked(rowKeyValue))}
          {@const rowExpanded = hasExpandCol && isRowExpanded(rowKeyValue)}
          {@const resolvedHref = rowHref?.(row, rowKeyValue)}
          {@const rowCtx = { row, key: rowKeyValue, rowIndex: dataIndex, expanded: rowExpanded, selected: rowSelected, href: resolvedHref }}
          <tr
            data-table-row
            data-table-row-selected={rowSelected ? "" : undefined}
            data-table-row-inspected={inspectedRow === rowKeyValue ? "" : undefined}
            data-table-row-expanded={rowExpanded ? "" : undefined}
            data-row-arriving={arriving.has(rowKeyValue) ? "" : undefined}
            style:--reddb-arrival-step={arriving.get(rowKeyValue)}
            aria-rowindex={dataIndex + 2}
            aria-selected={selectable || hasSelectCol ? rowSelected : undefined}
            class={dataTableRowClass(dataIndex, striped, selectable, rowSelected, dividers, rowExpanded, inspectedRow === rowKeyValue)}
            onpointerover={oninspectedrowchange && (event => inspection.enter(event, rowKeyValue, oninspectedrowchange!))}
            onpointerout={oninspectedrowchange && inspection.leave}
            onpointercancel={oninspectedrowchange && inspection.leave}
            onfocusin={oninspectedrowchange && (event => inspection.enter(event, rowKeyValue, oninspectedrowchange!))}
            onfocusout={oninspectedrowchange && inspection.leave}
            oncontextmenu={(event) => {
              if (!rowMenuItems) return;
              event.preventDefault();
              openRowMenuAt(rowKeyValue, row, event.clientX, event.clientY);
            }}
          >
            {#if hasSelectCol}
              <td class={dataTableCellClass(dividers, size, "w-10 px-[var(--reddb-spatial-inset-sm)]")}>
                <input
                  type="checkbox"
                  data-table-select-row
                  aria-label={`Select row ${dataIndex + 1}`}
                  checked={isRowChecked(rowKeyValue)}
                  onclick={(e) => e.stopPropagation()}
                  onchange={() => toggleRowChecked(rowKeyValue)}
                  class="size-4 cursor-pointer rounded-sm border border-control-edge accent-[var(--reddb-color-primary)] focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus"
                />
              </td>
            {/if}
            {#if hasExpandCol}
              <td class={dataTableCellClass(dividers, size, "w-9 px-[var(--reddb-spatial-gap-sm)]")}>
                <button
                  type="button"
                  data-table-expand-toggle
                  aria-expanded={rowExpanded}
                  aria-label={rowExpanded ? `Collapse row ${dataIndex + 1}` : `Expand row ${dataIndex + 1}`}
                  onclick={(e) => {
                    e.stopPropagation();
                    toggleRowExpanded(rowKeyValue);
                  }}
                  class={quietControl({
                    ink: rowExpanded ? "foreground" : "muted",
                    class: "inline-flex size-6 items-center justify-center rounded-sm font-code text-caption",
                  })}
                >
                  <span
                    aria-hidden="true"
                    class={`inline-block transition-transform duration-[var(--reddb-motion-press-duration)] ${rowExpanded ? "rotate-90" : ""}`}
                  >›</span>
                </button>
              </td>
            {/if}
            {#each visibleColumns as column, columnPosition (column.key)}
              {@const original = row[column.key]}
              {@const value = valueWithChanges(original, activeChanges, rowKeyValue, column.key)}
              <td
                data-table-cell
                data-cell-receipt={receipts.get(receiptKey(rowKeyValue, column.key))}
                data-cell-row={rowPosition}
                data-cell-column={columnPosition}
                aria-colindex={columnPosition + 1}
                aria-readonly={!canEdit(row, column)}
                data-align={column.align ?? "start"}
                tabindex={tabRow === rowPosition && active.column === columnPosition ? 0 : -1}
                class={dataTableCellClass(dividers, size, `focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-focus ${dataTableAlignment(column.align)} ${pinClass(column)}`)}
                onclick={(event) => {
                  active = { row: rowPosition, column: columnPosition };
                  event.currentTarget.focus();
                  if (!canEdit(row, column)) selectRow(row, rowPosition);
                }}
                ondblclick={() => beginEdit(row, rowPosition, column, columnPosition, value)}
                onkeydown={(event) =>
                  handleCellKeydown(
                    event,
                    row,
                    rowPosition,
                    column,
                    columnPosition,
                    value,
                  )}
              >
                {#if editing?.rowKey === rowKeyValue && editing.columnKey === column.key}
                  <Input
                    bind:ref={editor}
                    data-table-editor
                    onclick={(event) => event.stopPropagation()}
                    aria-label={`Edit ${column.header} for row ${dataIndex + 1}`}
                    value={editing.input}
                    oninput={(event) => {
                      if (editing) editing.input = event.currentTarget.value;
                    }}
                    onkeydown={handleEditorKeydown}
                    onblur={() => finishEdit(true, false)}
                    class="h-[var(--reddb-spatial-control-height-sm)] w-full px-[var(--reddb-spatial-inset-sm)]"
                  />
                {:else if hasChange(rowKeyValue, column.key)}
                  {#if column.align === "end"}
                    <span data-table-pending>{textFor(column, value, row)}</span>
                  {:else}
                    <span class={dataTableLine}><span data-table-pending class={dataTableText()} title={textFor(column, value, row)}>{textFor(column, value, row)}</span></span>
                  {/if}
                {:else if cell}
                  {@render cell({ row, column, value, text: textFor(column, value, row), href: resolvedHref })}
                {:else if resolvedHref && column.key === primaryLinkKey}
                  <span class={column.align === "end" ? "" : dataTableLine}><a
                    href={resolvedHref}
                    onclick={(e) => e.stopPropagation()}
                    title={column.align === "end" ? undefined : textFor(column, value, row)}
                    class={quietControl({
                      ink: "foreground",
                      class: "-mx-1 inline-flex max-w-full items-center rounded-sm px-1 font-medium underline-offset-4 hover:underline",
                    })}
                  ><span class={column.align === "end" ? "" : dataTableText()}>{textFor(column, value, row)}</span></a></span>
                {:else if column.align === "end"}
                  {textFor(column, value, row)}
                {:else}
                  <span class={dataTableLine}><span class={dataTableText()} title={textFor(column, value, row)}>{textFor(column, value, row)}</span></span>
                {/if}
              </td>
            {/each}
            {#if hasActionsCol}
              <td
                data-table-row-actions
                class={dataTableCellClass(dividers, size, "px-[var(--reddb-spatial-inset-sm)] text-end")}
              >
                <div class="inline-flex items-center justify-end gap-[var(--reddb-spatial-gap-sm)] whitespace-nowrap">
                  {#if rowActions}
                    <div
                      class={`inline-flex items-center gap-[var(--reddb-spatial-gap-sm)] transition-opacity duration-[var(--reddb-motion-press-duration)] ${
                        actionsReveal === "hover" && !rowSelected && !rowExpanded && rowMenuState?.key !== rowKeyValue
                          ? "opacity-0 group-hover/row:opacity-100 group-focus-within/row:opacity-100"
                          : "opacity-100"
                      }`}
                    >
                      {@render rowActions(rowCtx)}
                    </div>
                  {/if}
                  {#if rowMenuItems}
                    <button
                      type="button"
                      data-table-row-menu-trigger
                      aria-haspopup="menu"
                      aria-expanded={rowMenuState?.key === rowKeyValue}
                      aria-label={`${rowMenuLabel} for row ${dataIndex + 1}`}
                      onclick={(e) => openRowMenuFromTrigger(e, rowKeyValue, row)}
                      class={quietControl({
                        ink: rowMenuState?.key === rowKeyValue ? "foreground" : "muted",
                        selected: rowMenuState?.key === rowKeyValue,
                        class: "inline-flex size-7 items-center justify-center rounded-sm font-code text-label leading-tight",
                      })}
                    ><Icon icon="ellipsis" size="md" /></button>
                  {/if}
                </div>
              </td>
            {/if}
          </tr>
          {#if rowExpanded && expandedRow}
            <tr
              data-table-expanded-row
              class={dividers === "none" ? appearance.expandedRowBorderless : appearance.expandedRow}
            >
              <td colspan={totalColSpan} class="p-0">
                <div class={appearance.expandedPanel}>
                  {@render expandedRow(rowCtx)}
                </div>
              </td>
            </tr>
          {/if}
          {/if}
        {:else}
          <tr>
            <td
              colspan={totalColSpan}
              data-table-empty
              class="px-[var(--reddb-spatial-inset-md)] py-[var(--reddb-spatial-inset-md)] text-center text-ink-muted"
              >{#if empty}{@render empty()}{:else}{emptyMessage}{/if}</td>
          </tr>
        {/each}
        {#if windowed.offsetBottom > 0}
          <tr aria-hidden="true">
            <td colspan={totalColSpan} style:height={`${windowed.offsetBottom}px`}></td>
          </tr>
        {/if}
        {/if}
      </tbody>
    </table>
  </div>

  {#if rowMenuState && rowMenuItems}
    {@const items = rowMenuItems(rowMenuState.row, rowMenuState.key)}
    {#if items.length > 0}
      <div
        role="menu"
        aria-label={rowMenuLabel}
        data-table-popover
        data-table-row-menu
        style:left={`${rowMenuState.x}px`}
        style:top={`${rowMenuState.y}px`}
        class="fixed z-[var(--reddb-layer-dropdown)] min-w-52 rounded-md border border-elevation-overlay-border bg-elevation-overlay-surface p-[var(--reddb-spatial-gap-sm)] text-elevation-overlay-foreground shadow-elevation-overlay"
      >
        {#each items as item, idx (item.id)}
          {@const prevSection = idx > 0 ? items[idx - 1]?.section : undefined}
          {#if item.section && item.section !== prevSection}
            {#if idx > 0}
              <div role="separator" class="my-1 border-t border-muted"></div>
            {/if}
            <div class="px-2 py-1 text-caption font-medium uppercase tracking-wide text-ink-muted">
              {item.section}
            </div>
          {/if}
          {#if item.href}
            <a
              role="menuitem"
              href={item.href}
              target={item.target}
              onclick={() => activateActionItem(item)}
              class={quietControl({
                ink: item.tone === "danger" ? "inherit" : "foreground",
                class: `flex w-full items-center justify-between gap-[var(--reddb-spatial-gap-lg)] rounded-sm px-2 py-1.5 text-caption no-underline ${item.tone === "danger" ? "text-feedback-danger-foreground" : ""}`,
              })}
            >
              <span>{item.label}</span>
              {#if item.shortcut}<span class="font-code text-caption text-ink-muted">{item.shortcut}</span>{/if}
            </a>
          {:else}
            <button
              type="button"
              role="menuitem"
              disabled={item.disabled}
              onclick={() => activateActionItem(item)}
              class={quietControl({
                ink: item.tone === "danger" ? "inherit" : "foreground",
                class: `flex w-full items-center justify-between gap-[var(--reddb-spatial-gap-lg)] rounded-sm px-2 py-1.5 text-left text-caption ${item.tone === "danger" ? "text-feedback-danger-foreground" : ""}`,
              })}
            >
              <span>{item.label}</span>
              {#if item.shortcut}<span class="font-code text-caption text-ink-muted">{item.shortcut}</span>{/if}
            </button>
          {/if}
        {/each}
      </div>
    {/if}
  {/if}

  {#if pagination.pageCount > 1}
    <Pagination
      label={`${caption} pages`}
      pages={paginationWindow(pagination.page, pagination.pageCount)}
      pageCount={pagination.pageCount}
      onpagechange={goToPage}
      previousLabel="Previous"
      nextLabel="Next"
      status={`Page ${pagination.page} of ${pagination.pageCount}`}
      class={appearance.pager}
    />
  {/if}
</div>
