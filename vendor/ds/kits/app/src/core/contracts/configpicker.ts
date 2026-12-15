/** Portable ConfigPicker contract: compact trigger + searchable cascading flyout picker + optional metrics footer panel. */

export type ConfigPickerSide = "top" | "bottom";
export type ConfigPickerAccent =
  | "primary"
  | "series-1"
  | "series-2"
  | "series-3"
  | "series-4"
  | "series-5"
  | "series-6"
  | "muted";
export type ConfigPickerMetricTone = "success" | "warning" | "danger" | "info" | "neutral";

/** One selectable option inside a lateral cascading flyout (e.g., Thinking effort tier or Model under a Provider). */
export interface ConfigPickerSubOption {
  readonly id: string;
  readonly label: string;
  readonly description?: string;
  readonly badge?: string;
  readonly info?: string;
  readonly disabled?: boolean;
  readonly keywords?: readonly string[];
}

/** One primary row inside the ConfigPicker menu. */
export interface ConfigPickerItem {
  readonly id: string;
  readonly label: string;
  /** Optional group heading for visual organization. */
  readonly group?: string;
  /** Secondary muted summary shown beside the label (e.g., `"High"`, `"Medium"`, `"128k"`). */
  readonly detail?: string;
  /** Optional compact pill badge (e.g., `"New"`, `"Fast"`, `"Local"`). */
  readonly badge?: string;
  /** Optional informational tooltip shown via a discreet `(i)` indicator. */
  readonly info?: string;
  /** Optional short decorative glyph/symbol rendered in the leading icon slot (e.g., `"✦"`, `"✳"`, `"◉"`). */
  readonly iconText?: string;
  /** Semantic color token applied to the leading icon slot. */
  readonly accent?: ConfigPickerAccent;
  readonly disabled?: boolean;
  /** Additional search terms matched when `searchable` is enabled. */
  readonly keywords?: readonly string[];
  /** Optional lateral flyout heading (e.g., `"Thinking effort"`, `"Anthropic Models"`). */
  readonly subHeading?: string;
  /** Optional tooltip text on the flyout heading's `(i)` indicator. */
  readonly subInfo?: string;
  /** Selectable sub-options rendered in the cascading lateral flyout. */
  readonly subOptions?: readonly ConfigPickerSubOption[];
  /** Default/remembered sub-option id for this item when no active `subValue` overrides it. */
  readonly subValue?: string;
}

/** One quota or telemetry ring entry inside the optional footer flyout panel (e.g., Weekly limit / 5h limit). */
export interface ConfigPickerMetric {
  readonly id: string;
  readonly label: string;
  /** Secondary line below the label (e.g., `"Resets in 5d 22h"`). */
  readonly subtitle?: string;
  /** Right-aligned text beside the progress ring (e.g., `"65% left"`). */
  readonly valueText: string;
  /** 0..100 completion percentage rendered in the radial ring. */
  readonly percent: number;
  readonly tone?: ConfigPickerMetricTone;
}

/** Named group of metrics inside the footer flyout panel. */
export interface ConfigPickerMetricGroup {
  readonly heading: string;
  readonly metrics: readonly ConfigPickerMetric[];
}

/** Footer row (e.g., `"View Usage"`) that reveals a rich lateral metrics flyout on hover/focus. */
export interface ConfigPickerFooterPanel {
  readonly id: string;
  readonly label: string;
  readonly heading?: string;
  readonly groups: readonly ConfigPickerMetricGroup[];
}

export interface ConfigPickerContract {
  /** Accessible name for the trigger and popover. */
  label: string;
  /** Visible compact heading inside the top of the popover (e.g., `"Model"`, `"Provider"`). */
  heading?: string;
  /** Primary selectable entries, optionally carrying cascading `subOptions`. */
  items: readonly ConfigPickerItem[];
  /** Active primary item `id`. */
  value?: string;
  /** Active sub-option `id` for the selected primary item. */
  subValue?: string;
  /** Fallback text on the trigger when no item matches `value`. Defaults to `"Select…"`. */
  placeholder?: string;
  /** Shows an integrated instant search field at the top of the popover. Defaults to `true`. */
  searchable?: boolean;
  /** Placeholder text inside the search field. Defaults to `"Search…"`. */
  searchPlaceholder?: string;
  /** Text rendered when no item matches the search query. Defaults to `"No matching options"`. */
  emptyMessage?: string;
  /** Preferred vertical opening side (`"top"` for bottom chat composers, `"bottom"` for toolbars). Defaults to `"bottom"`. */
  side?: ConfigPickerSide;
  /** Controlled open state. */
  open?: boolean;
  /** Initial uncontrolled open state. Defaults to `false`. */
  defaultOpen?: boolean;
  /** Disables opening the picker. */
  disabled?: boolean;
  /** Optional footer row opening a lateral usage/metrics flyout panel. */
  footerPanel?: ConfigPickerFooterPanel;
}

export interface FilteredConfigPickerItem {
  readonly item: ConfigPickerItem;
  readonly matchedSubOptions?: readonly ConfigPickerSubOption[];
}

/** Filter items and nested sub-options case-insensitively across labels, details, badges and keywords. */
export function filterConfigPickerItems(
  items: readonly ConfigPickerItem[],
  query: string,
): readonly FilteredConfigPickerItem[] {
  const q = query.trim().toLowerCase();
  if (!q) return items.map((item) => ({ item }));

  const matchesText = (...parts: Array<string | undefined>): boolean =>
    parts.some((p) => Boolean(p && p.toLowerCase().includes(q)));

  const results: FilteredConfigPickerItem[] = [];
  for (const item of items) {
    const itemHit =
      matchesText(item.label, item.group, item.detail, item.badge, item.info, item.subHeading) ||
      Boolean(item.keywords?.some((kw) => kw.toLowerCase().includes(q)));

    const subHits = item.subOptions?.filter(
      (sub) =>
        matchesText(sub.label, sub.description, sub.badge, sub.info) ||
        Boolean(sub.keywords?.some((kw) => kw.toLowerCase().includes(q))),
    );

    if (itemHit) {
      results.push({ item });
    } else if (subHits && subHits.length > 0) {
      results.push({ item, matchedSubOptions: subHits });
    }
  }
  return results;
}

/** Resolve the visible secondary label (`subOption.label` -> `item.detail`) for an item. */
export function resolveConfigPickerDetail(
  item: ConfigPickerItem,
  activeItemId: string | undefined,
  activeSubValue: string | undefined,
): string | undefined {
  const chosenSubId = item.id === activeItemId ? (activeSubValue ?? item.subValue) : item.subValue;
  if (chosenSubId && item.subOptions?.length) {
    const sub = item.subOptions.find((s) => s.id === chosenSubId);
    if (sub) return sub.label;
  }
  return item.detail;
}
