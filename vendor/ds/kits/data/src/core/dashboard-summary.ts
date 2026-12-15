/** Totals for the whole applied result or for one group in it. */
export interface DashboardTotals {
  /** Number of source rows, including missing readings. */
  readonly count: number;
  /** Number of null, undefined or non-finite readings. */
  readonly missing: number;
  /** Sum of the available readings, or null when none were measured. */
  readonly total: number | null;
}

export interface DashboardGroup<Key> extends DashboardTotals {
  /** Identity shared by the table, chart and filter action. */
  readonly key: Key;
}

export interface DashboardSummary<Key> extends DashboardTotals {
  /** Groups in first occurrence order, including groups without a reading. */
  readonly groups: readonly DashboardGroup<Key>[];
  /** Resolve a stable identity without depending on a chart or table index. */
  group(key: Key): DashboardGroup<Key> | undefined;
}

/**
 * Summarize a measure across all filtered rows before sorting or pagination.
 * Keep raw units until presentation. A measured zero participates in the sum.
 */
export function summarizeDashboard<Row, Key>(
  rows: Iterable<Row>,
  keyOf: (row: Row) => Key,
  measure: (row: Row) => number | null | undefined,
): DashboardSummary<Key> {
  const groups = new Map<Key, { key: Key; count: number; missing: number; total: number | null }>();
  let count = 0;
  let missing = 0;
  let total: number | null = null;
  for (const row of rows) {
    const key = keyOf(row);
    let group = groups.get(key);
    if (!group) {
      group = { key, count: 0, missing: 0, total: null };
      groups.set(key, group);
    }
    count++;
    group.count++;
    const value = measure(row);
    if (value == null || !Number.isFinite(value)) {
      missing++;
      group.missing++;
    } else {
      total = (total ?? 0) + value;
      group.total = (group.total ?? 0) + value;
    }
  }
  return { count, missing, total, groups: [...groups.values()], group: key => groups.get(key) };
}

/**
 * Pick a KPI drill-down target from distinct choices in report order.
 * Skip absent or non-finite scores, keep the first tie and suppress a sole choice.
 * Return null from score to exclude a candidate, for example when its count is zero.
 */
export function dashboardLeader<Item>(
  choices: readonly Item[],
  score: (item: Item) => number | null | undefined,
): Item | undefined {
  if (choices.length < 2) return;
  let best: Item | undefined;
  let highest = -Infinity;
  for (const item of choices) {
    const value = score(item);
    if (value != null && Number.isFinite(value) && value > highest) {
      best = item;
      highest = value;
    }
  }
  return best;
}
