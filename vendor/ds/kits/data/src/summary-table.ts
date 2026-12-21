import type { SummaryColumn } from "./core/contracts/summarytable";
import { summaryTable } from "./summary-table.variants";

export type SummaryTier = "narrow" | "medium" | "wide";

export function summaryColumns(columns: readonly SummaryColumn[], tier: SummaryTier) {
  const visible = columns.filter(column => !column.priority || tier === "wide" || column.priority === tier);
  return visible.length || !columns.length ? visible : [columns[0]!];
}

/** Follow container roles even when the sidebar changes width without a viewport resize. */
export function observeSummary(node: HTMLElement, update: (tier: SummaryTier) => void) {
  if (typeof ResizeObserver === "undefined") return () => {};
  const style = getComputedStyle(node);
  const observer = new ResizeObserver(([entry]) => {
    if (!entry) return;
    const rem = parseFloat(getComputedStyle(node.ownerDocument.documentElement).fontSize);
    const width = entry.contentRect.width;
    update(width < parseFloat(style.getPropertyValue("--reddb-container-xl")) * rem ? "narrow"
      : width < parseFloat(style.getPropertyValue("--reddb-container-4xl")) * rem ? "medium" : "wide");
  });
  observer.observe(node);
  return () => observer.disconnect();
}

/**
 * The Spec's root (summary-table.spec.json) as the container the column tiers query,
 * and the fixed, unwrapped table they lay out. The size is DataTable's row height.
 */
export const summaryStyles = {
  root: summaryTable(),
  table: "table-fixed whitespace-nowrap",
};
