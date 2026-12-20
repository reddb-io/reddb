import type { ToolbarItem } from "../composites/command-surfaces.behavior";
import type { FilterPanelContract } from "./contracts/filterpanel";

type Values = Record<string, string[]>;

/** Selection is independent of the available options, which can change on a server round-trip. */
export function filterSummary(
  { groups, activeCount, showActive, criteria = [] }: Pick<FilterPanelContract, "groups" | "activeCount" | "showActive" | "criteria">,
  values: Values,
  query: string,
) {
  const count = activeCount ?? (Object.values(values).reduce((n, items) => n + items.length, 0)
    + criteria.length + Number(!!query.trim()));
  const tags = !showActive ? [] : Object.entries(values).flatMap(([key, items]) => {
    const group = groups.find(item => item.key === key);
    return items.map(value => {
      const option = group?.options.find(item => item.value === value);
      return {
        id: JSON.stringify([key, value]),
        label: (group?.legend ?? key) + " · " + (option?.label ?? value),
        disabled: !!option?.disabled,
        remove: () => ({ ...values, [key]: items.filter(item => item !== value) }),
      };
    });
  });
  return { count, tags };
}

interface FilterCommandState {
  /** Links share the panel, so its filters can be hidden. */
  toggles: boolean;
  shown: boolean;
  controls: string;
  count: number;
  clearable?: boolean;
  filterLabel: string;
  showLabel: string;
  hideLabel: string;
  clearLabel: string;
  ontoggle: () => void;
  onclear: () => void;
}

/** The commands every filter panel offers first in its footer bar. */
export function filterCommands(state: FilterCommandState): ToolbarItem[] {
  const items: ToolbarItem[] = [];
  if (state.toggles) {
    const verb = state.shown ? state.hideLabel : state.showLabel;
    items.push({
      id: "toggle-filters", icon: "funnel", expanded: state.shown, controls: state.controls, onselect: state.ontoggle,
      label: `${verb} ${state.filterLabel.toLowerCase()}${state.count ? ` (${state.count})` : ""}`,
    });
  }
  if (state.clearable) items.push({ id: "clear-filters", icon: "funnel-x", label: state.clearLabel, disabled: !state.count, onselect: state.onclear });
  return items;
}
