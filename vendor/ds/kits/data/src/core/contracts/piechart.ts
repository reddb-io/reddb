import type { PieSlice } from "../circular-chart";
import type { ChartPalette } from "../chart-color";
import type { ChartHeight, ChartLayout } from "../../chart";
import type { CircularChartSize } from "../../circular-chart.variants";
/** Portable pie chart contract, with independently controlled selection. */
export interface PieChartContract {
  /** Nonnegative contributions with unique stable ids. */
  data: readonly PieSlice[];
  /** Visible chart title and accessible name. */
  label: string;
  /** Context, unit or sampling explanation. */
  description?: string;
  /** Entity-id color token map, overridden by each item's color. */
  palette?: ChartPalette;
  /** Selected slice id, or null for the total. Omit to follow the nearest VizSyncGroup or local selection. Bindable. */
  selected?: string | null;
  /** Enables pointer and keyboard selection; defaults to true. */
  interactive?: boolean;
  /** Formats exact values in the center, legend and data table. */
  format?: (value: number) => string;
  /** Compact toggles or no legend. Defaults to compact. */
  legend?: "compact" | "hidden";
  /** Labels on sufficiently large slices; exact readings always remain in the table. */
  labels?: "none" | "value" | "percent";
  /** Shared compact or roomy chart chrome; defaults to roomy. */
  layout?: ChartLayout;
  /** Plot height in md controls, relative to Density: `"xs"` and `"sm"` three rows, `"md"` six, `"lg"` ten. Omitted, roomy uses ten rows and dense uses six; an explicit size wins. */
  size?: CircularChartSize;
  /** Plot height in pixels, or fill for a bounded parent. */
  height?: ChartHeight;
  /** Offers the viewport-filling expanded chart. Defaults to true. */
  expandable?: boolean;
  /** Expanded view state, bindable. */
  expanded?: boolean;
}
