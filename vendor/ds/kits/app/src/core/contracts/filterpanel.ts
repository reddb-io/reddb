import type { CategoryFilterOption } from "../../composites/category-filter.variants";

/** A named set of independent choices. */
export interface FilterGroup {
  /** Stable selection key. */
  key: string;
  /** Visible category heading. */
  legend: string;
  /** Available values with caller-computed counts. */
  options: readonly CategoryFilterOption[];
}

/** A search-first sidebar with counted filter groups, persistent actions and an optional resize edge. */
export interface FilterPanelContract {
  /** Accessible name of the sidebar. */
  title: string;
  /** Counted choices grouped by stable key. */
  groups: readonly FilterGroup[];
  /** Selected values by key. Empty groups leave the results unrestricted. */
  value?: Record<string, string[]>;
  /** Allow dragging and collapsing the inline end. */
  resizable?: boolean;
}
