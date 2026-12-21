// Which rows of a live collection just arrived, so they can enter on the
// motion level's settle spring one stagger step apart. Framework-independent:
// the Svelte and React DataTable and EventLog share it, and the GPUI Kit
// mirrors it in `base::motion::Arrivals`.

/** Stagger steps in one arrival: rows past the last step enter with it. Matches the tokens' `STAGGER_STEPS`. */
export const ARRIVAL_STEPS = 8;

/**
 * How long an arrival is remembered, in ms: the longest settle (travel)
 * spring (springy, 590ms) plus every stagger step at the slowest level
 * (56ms × 7), rounded up. A row that mounts later than this (a virtualized row
 * scrolled into view) does not animate.
 */
export const ARRIVAL_MEMORY_MS = 1000;

/**
 * The rows in `keys` that arrived since `previous`, each with its stagger step
 * in display order. Nothing arrives on the first load (`previous` undefined or
 * empty) or when every key changed at once, which is a new result, not new rows.
 */
export function arrivals<K>(previous: ReadonlySet<K> | undefined, keys: readonly K[]): Map<K, number> {
  const arrived = new Map<K, number>();
  if (!previous || previous.size === 0) return arrived;
  let kept = 0;
  for (const key of keys) {
    if (previous.has(key)) kept++;
    else arrived.set(key, Math.min(arrived.size, ARRIVAL_STEPS - 1));
  }
  return kept === 0 ? new Map() : arrived;
}

/**
 * Remembers what a live collection held and which rows arrived in its last
 * updates, for a component to mark them. `update` returns the rows to mark
 * now: those that arrived within `ARRIVAL_MEMORY_MS`, with their steps.
 */
export class ArrivalTracker<K> {
  #seen: Set<K> | undefined;
  #arrived = new Map<K, { step: number; at: number }>();

  update(keys: readonly K[], now: number): Map<K, number> {
    for (const [key, step] of arrivals(this.#seen, keys)) this.#arrived.set(key, { step, at: now });
    this.#seen = new Set(keys);
    return this.current(now);
  }

  /** The rows still arriving at `now`. */
  current(now: number): Map<K, number> {
    const marked = new Map<K, number>();
    for (const [key, { step, at }] of this.#arrived) {
      if (now - at >= ARRIVAL_MEMORY_MS || !this.#seen?.has(key)) this.#arrived.delete(key);
      else marked.set(key, step);
    }
    return marked;
  }
}
