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
