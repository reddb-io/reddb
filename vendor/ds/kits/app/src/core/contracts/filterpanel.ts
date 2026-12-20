import type { ToolbarItem } from "../../composites/command-surfaces.behavior";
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
  /** Commands beside the title, such as New or Hide menu. */
  headerItems?: readonly ToolbarItem[];
  /** Commands on the search line, such as Saved views. */
  searchItems?: readonly ToolbarItem[];
  /** Your commands in the bar at the foot of the panel. They follow the built-in ones that show, hide and clear the filters. */
  footerItems?: readonly ToolbarItem[];
  /** Name of the menu that holds commands that do not fit. Defaults to More. */
  moreLabel?: string;
  /** Live result count, formatted by the caller. */
  resultLabel?: string;
  /** Allow dragging and collapsing the inline end. */
  resizable?: boolean;
  /** With navigation, show filters below a short menu or replace its links. */
  placement?: "below" | "replace";
  /** Controlled visibility when navigation is supplied. */
  open?: boolean;
  /** Initial visibility with navigation. Defaults to shown below the links and hidden when they replace them. Otherwise filters are always visible. */
  defaultOpen?: boolean;
  /** Accessible verb the filter toggle uses while the filters are hidden. */
  showLabel?: string;
  /** Accessible verb the filter toggle uses while the filters are shown. */
  hideLabel?: string;
  /** Name of the filter region and its toggle. */
  filterLabel?: string;
  /** Include search or other external criteria in the toggle count. */
  activeCount?: number;
  /** Use uppercase headings with leading rules. Defaults on with navigation. */
  grouped?: boolean;
}
