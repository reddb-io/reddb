// A ripple: cells that change together re-enter one after another, outward
// from an origin cell, by their distance from it in two dimensions. Each
// re-enters as an arriving row does (`reddb-row-arrive`: it rises into place
// and fades in on the settle spring), after `--reddb-arrival-step` stagger
// steps. Framework-independent: the Svelte and React StateGrid share it, and
// the GPUI Kit mirrors it in `base::motion::Ripple`.

import { ARRIVAL_STEPS } from "./arrivals";

/** A cell's centre, relative to any fixed point. */
export interface RipplePoint {
  x: number;
  y: number;
}

/**
 * The cells that changed since `previous`, in display order: those whose state
 * changed, and those that arrived. Nothing changes on the first render
 * (`previous` undefined or empty) or when no cell stayed, which is a new grid.
 */
export function rippleChanges<K, S>(
  previous: ReadonlyMap<K, S> | undefined,
  cells: ReadonlyArray<readonly [K, S]>,
): { changed: K[]; arrived: Set<K> } {
  const changed: K[] = [];
  const arrived = new Set<K>();
  if (!previous || previous.size === 0) return { changed, arrived };
  let kept = 0;
  for (const [key, state] of cells) {
    if (!previous.has(key)) {
      changed.push(key);
      arrived.add(key);
    } else {
      kept++;
      if (!Object.is(previous.get(key), state)) changed.push(key);
    }
  }
  return kept === 0 ? { changed: [], arrived: new Set() } : { changed, arrived };
}

/** The ripple's easing over distance: the wave leaves the origin quickly and slows as it spreads (quadratic ease-out). */
export function rippleEase(share: number): number {
  const x = Math.min(1, Math.max(0, share));
  return 1 - (1 - x) * (1 - x);
}

/**
 * Each changed cell's stagger step, 0 to `ARRIVAL_STEPS - 1` and fractional:
 * its distance from the origin's centre over the farthest cell's, eased. The
 * origin is the cell named, or else the first changed cell. A cell with no
 * centre (one that just arrived) takes the last step. Steps are rounded to
 * hundredths so web and GPUI agree.
 */
export function rippleSteps<K>(
  centres: ReadonlyMap<K, RipplePoint>,
  changed: readonly K[],
  origin?: K | null,
): Map<K, number> {
  const steps = new Map<K, number>();
  const last = ARRIVAL_STEPS - 1;
  const from =
    (origin != null ? centres.get(origin) : undefined) ??
    changed.map((key) => centres.get(key)).find((point) => point !== undefined);
  let farthest = 0;
  if (from) for (const point of centres.values()) farthest = Math.max(farthest, Math.hypot(point.x - from.x, point.y - from.y));
  for (const key of changed) {
    const point = centres.get(key);
    if (!point || !from) {
      steps.set(key, last);
      continue;
    }
    const share = farthest > 0 ? Math.hypot(point.x - from.x, point.y - from.y) / farthest : 0;
    steps.set(key, Math.round(rippleEase(share) * last * 100) / 100);
  }
  return steps;
}

const clears = new WeakMap<HTMLElement, (event: AnimationEvent) => void>();

/**
 * Starts a ripple across `cells` (each changed cell's element) in a rendered
 * grid: measures each kept cell's centre, then marks every changed cell
 * `data-row-arriving` with its `--reddb-arrival-step`. `arrived` cells take the
 * last step. A cell already rippling restarts. The marks clear when each
 * cell's entrance ends; calm and reduced motion have no entrance, so the cell
 * is simply there.
 */
export function ripple<K>(
  cells: ReadonlyMap<K, HTMLElement>,
  changed: readonly K[],
  arrived: ReadonlySet<K>,
  origin?: K | null,
): void {
  if (changed.length === 0) return;
  const centres = new Map<K, RipplePoint>();
  for (const [key, element] of cells) {
    if (arrived.has(key)) continue;
    const box = element.getBoundingClientRect();
    centres.set(key, { x: box.left + box.width / 2, y: box.top + box.height / 2 });
  }
  for (const [key, step] of rippleSteps(centres, changed, origin)) {
    const element = cells.get(key);
    if (!element) continue;
    const previous = clears.get(element);
    if (previous) {
      element.removeEventListener("animationend", previous);
      element.removeEventListener("animationcancel", previous);
    }
    element.style.setProperty("--reddb-arrival-step", String(step));
    if (element.hasAttribute("data-row-arriving")) {
      // Restart: drop the entrance, let style recalculate, then mark it again.
      element.removeAttribute("data-row-arriving");
      void element.offsetWidth;
    }
    element.setAttribute("data-row-arriving", "");
    const clear = (event: AnimationEvent) => {
      if (event.target !== element) return;
      element.removeAttribute("data-row-arriving");
      element.style.removeProperty("--reddb-arrival-step");
      element.removeEventListener("animationend", clear);
      element.removeEventListener("animationcancel", clear);
      clears.delete(element);
    };
    clears.set(element, clear);
    element.addEventListener("animationend", clear);
    element.addEventListener("animationcancel", clear);
  }
}

/** A rendered grid's cells by key: each child of `container` that carries `attribute`. */
export function rippleCells(container: Element, attribute = "data-entity-id"): Map<string, HTMLElement> {
  const cells = new Map<string, HTMLElement>();
  for (const child of container.children) {
    const key = child.getAttribute(attribute);
    if (key !== null && child instanceof HTMLElement) cells.set(key, child);
  }
  return cells;
}

/** Remembers a grid's cell states between renders, for `ripple`. */
export class RippleTracker<K, S> {
  #states: Map<K, S> | undefined;

  /** Reads the cells in display order; returns what changed since the last read. */
  update(cells: ReadonlyArray<readonly [K, S]>): { changed: K[]; arrived: Set<K> } {
    const result = rippleChanges(this.#states, cells);
    this.#states = new Map(cells);
    return result;
  }
}
