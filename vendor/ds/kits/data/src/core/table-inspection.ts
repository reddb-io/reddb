import type { TableRowKey } from "../table";

type Report = (key: TableRowKey | null) => void;
type Boundary = { currentTarget: HTMLTableRowElement; relatedTarget?: EventTarget | null; pointerType?: string };

/** An inspected row never moves selection, keyboard focus or the current page. */
export function createTableInspection() {
  let current: HTMLTableRowElement | null = null;
  let report: Report | undefined;

  function clear() {
    const notify = report;
    current = null;
    report = undefined;
    notify?.(null);
  }

  return {
    enter(event: Boundary, key: TableRowKey, notify: Report) {
      if (event.pointerType === "touch" || current === event.currentTarget) return;
      current = event.currentTarget;
      report = notify;
      notify(key);
    },
    leave(event: Boundary) {
      if (!current || current !== event.currentTarget || event.pointerType === "touch") return;
      // A move between cells or rows of this grid goes straight to the next key.
      const next = event.relatedTarget;
      if (next instanceof Element && next.closest("tr[data-table-row]")?.closest("table") === current.closest("table")) return;
      clear();
    },
    // A removed row may never dispatch pointerout or focusout.
    reconcile(grid: HTMLTableElement | null | undefined, notify: Report | undefined) {
      if (!current) return;
      if (!notify || !grid?.contains(current)) clear();
      else report = notify;
    },
    clear,
  };
}

/** Keep exactly one data row reachable after filtering, grouping or paging. */
export function tableTabRow(entries: readonly ({ kind: "row"; rowPosition: number } | { kind: "group" })[], active: number): number {
  const at = entries[active];
  if (at?.kind === "row" && at.rowPosition === active) return active;
  let first = -1;
  for (const entry of entries) {
    if (entry.kind !== "row") continue;
    if (entry.rowPosition === active) return active;
    if (first < 0) first = entry.rowPosition;
  }
  return first;
}
