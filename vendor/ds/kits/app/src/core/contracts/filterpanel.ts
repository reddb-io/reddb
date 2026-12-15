import type { CategoryFilterOption } from "../../composites/category-filter.variants";

/** A named set of independent choices. */
export interface FilterGroup {
  /** Stable selection key. */
  key: string;
  /** Visible category heading. */
  legend: string;
  /** Start this group closed unless it has checked values. */
  defaultCollapsed?: boolean;
  /** Available values with caller-computed counts. */
  options: readonly CategoryFilterOption[];
}

/** A selected criterion supplied by a separate control such as a date range. */
export interface FilterCriterion {
  /** Stable removal key. */
  id: string;
  /** Localized visible text. */
  label: string;
}

/** A search-first sidebar with counted filter groups, persistent actions and an optional resize edge. */
export interface FilterPanelContract {
  /** Accessible name of the sidebar. */
  title: string;
  /** Counted choices grouped by stable key. */
  groups: readonly FilterGroup[];
  /** Selected values by key. Empty groups leave the results unrestricted. */
  value?: Record<string, string[]>;
  /** Accessible name enabling the built-in search input. */
  searchLabel?: string;
  /** Search hint. Defaults to the search label. */
  placeholder?: string;
  /** Search string. Omit for local state. */
  query?: string;
  /** Show removable tags for checked options. */
  showActive?: boolean;
  /** Additional tags for externally owned selections. */
  criteria?: readonly FilterCriterion[];
  /** Accessible verb before each removable tag. */
  removeLabel?: string;
  /** Include a fixed reset command. */
  clearable?: boolean;
  /** Localized reset command. */
  clearLabel?: string;
  /** Live result count, formatted by the caller. */
  resultLabel?: string;
  /** Allow dragging and collapsing the inline end. */
  resizable?: boolean;
  /** With navigation, show filters below a short menu or replace its links. */
  placement?: "below" | "replace";
  /** Controlled visibility when navigation is supplied. */
  open?: boolean;
  /** Initial visibility with navigation. Otherwise filters are always visible. */
  defaultOpen?: boolean;
  /** Accessible label for the filter toggle and the contained filter region. */
  filterLabel?: string;
  /** Include search or other external criteria in the toggle count. */
  activeCount?: number;
  /** Use uppercase headings with leading rules. Defaults on with navigation. */
  grouped?: boolean;
}
