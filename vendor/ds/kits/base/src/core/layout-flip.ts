/**
 * FLIP for insert, remove and reorder. When a container's children change
 * (one is added, removed or moved), every child that stays slides from the
 * box it was drawn in to its new one. The layout box takes its final place at
 * once; the slide is a `translate` on the motion level's settle spring × the
 * Density tempo, siblings one stagger step apart (at most `LAYOUT_STAGGER_STEPS`).
 *
 * - Nothing moves on first render, on hydration, or when the container is
 *   resized: only a change of its children starts a slide.
 * - A new result set (fewer than half the children stay) lands at once, so a
 *   fresh set of rows or tiles never flies about.
 * - A child added appears in its place; one removed is gone at once (nothing
 *   waits on an exit); the others close the gap.
 * - A change mid-slide starts each child from where it is drawn, with the
 *   speed it had (`spring-retarget.ts`), and without a fresh stagger wait.
 * - Calm and reduced motion (no settle spring) land at once.
 *
 * GPUI's `LayoutFlip` (`native/gpui/src/base/motion.rs`) plans the same moves
 * from the boxes it drew last frame.
 */

import { carriedVelocity, settleSpring, springRun, springState, type SettleSpring, type SpringBox } from "./spring-retarget";

/** The stagger steps one change spreads its moves over, as the Tokens Layer's `STAGGER_STEPS`. */
export const LAYOUT_STAGGER_STEPS = 8;

/** A move one child makes: from `dx`, `dy` away from its new box, after `step` stagger steps. */
export interface LayoutMove<K> {
  key: K;
  dx: number;
  dy: number;
  step: number;
}

/**
 * The moves a change makes, from where each child was drawn (`drawn`) to its
 * new box (`next`, in display order). None on the first change (nothing was
 * drawn) or for a new result set; a child that moved under half a pixel stays.
 */
export function planLayoutMoves<K>(drawn: ReadonlyMap<K, SpringBox>, next: ReadonlyArray<readonly [K, SpringBox]>): LayoutMove<K>[] {
  const kept = next.filter(([key]) => drawn.has(key)).length;
  if (kept === 0 || kept * 2 < Math.max(drawn.size, next.length)) return [];
  const moves: LayoutMove<K>[] = [];
  for (const [key, box] of next) {
    const from = drawn.get(key);
    if (!from) continue;
    const dx = from.left - box.left;
    const dy = from.top - box.top;
    if (Math.abs(dx) < 0.5 && Math.abs(dy) < 0.5) continue;
    moves.push({ key, dx, dy, step: Math.min(moves.length, LAYOUT_STAGGER_STEPS - 1) });
  }
  return moves;
}

interface Run {
  animation: Animation;
  dx: number;
  dy: number;
  /** When the slide leaves its stagger wait, in `performance.now()` milliseconds. */
  start: number;
  /** Its stagger wait, in milliseconds. */
  delay: number;
  velocity: number;
  spring: SettleSpring;
}

/**
 * Milliseconds a run has slid at `now`, negative while it waits. Read from the
 * animation's own clock where the engine gives one: an engine may start it a
 * frame after `animate()`, and the next change must start from where it is drawn.
 */
function elapsed(run: Run, now: number): number {
  const time = run.animation.currentTime;
  return typeof time === "number" ? time - run.delay : now - run.start;
}

/** How far a run still sits from its box at `now`: the whole distance while it waits, 0 once settled. */
function remaining(run: Run, now: number): { x: number; y: number } {
  const seconds = elapsed(run, now) / 1000 / run.spring.tempo;
  if (seconds <= 0) return { x: run.dx, y: run.dy };
  const left = 1 - springState(run.spring, seconds, run.velocity).position;
  return run.animation.playState === "finished" ? { x: 0, y: 0 } : { x: run.dx * left, y: run.dy * left };
}

/** Milliseconds from a CSS time such as `24ms` or `0.024s`; 0 when absent. */
function cssTime(value: string): number {
  const amount = Number.parseFloat(value);
  if (!Number.isFinite(amount)) return 0;
  return value.trim().endsWith("ms") ? amount : amount * 1000;
}

/**
 * Slides `container`'s children between their boxes whenever they are added,
 * removed or reordered. Returns the cleanup. Use as a Svelte attachment or
 * from a React ref callback.
 */
export function layoutFlip(container: HTMLElement): () => void {
  if (typeof MutationObserver === "undefined" || typeof container.animate !== "function") return () => {};
  // Layout boxes, relative to the container, without any slide.
  const layout = new Map<Element, SpringBox>();
  const runs = new Map<Element, Run>();
  const children = () => [...container.children].filter((child): child is HTMLElement => child instanceof HTMLElement);

  const record = (now = performance.now()) => {
    const origin = container.getBoundingClientRect();
    layout.clear();
    for (const child of children()) {
      const box = child.getBoundingClientRect();
      const run = runs.get(child);
      const off = run ? remaining(run, now) : { x: 0, y: 0 };
      layout.set(child, { left: box.left - origin.left - off.x, top: box.top - origin.top - off.y, width: box.width, height: box.height });
    }
  };

  const resize = typeof ResizeObserver === "undefined" ? undefined : new ResizeObserver(() => record());
  const watch = () => {
    if (!resize) return;
    resize.disconnect();
    resize.observe(container);
    for (const child of children()) resize.observe(child);
  };

  const change = () => {
    const now = performance.now();
    // Where each child that stays was drawn: its last layout box plus what is left of its slide.
    const drawn = new Map<Element, SpringBox>();
    for (const [child, box] of layout) {
      if (child.parentElement !== container) continue;
      const run = runs.get(child);
      const off = run ? remaining(run, now) : { x: 0, y: 0 };
      drawn.set(child, { ...box, left: box.left + off.x, top: box.top + off.y });
    }
    const interrupted = new Map(runs);
    for (const run of runs.values()) run.animation.cancel();
    runs.clear();
    record(now);
    watch();
    const spring = settleSpring(container);
    if (!spring) return;
    const stagger = cssTime(getComputedStyle(container).getPropertyValue("--reddb-motion-stagger")) * spring.tempo;
    const moves = planLayoutMoves(drawn, children().map((child) => [child, layout.get(child)!] as const));
    for (const move of moves) {
      const child = move.key as HTMLElement;
      const start = drawn.get(child)!;
      const end = layout.get(child)!;
      const was = interrupted.get(child);
      const velocity = was
        ? carriedVelocity(
            spring,
            // The run it interrupts went from `d` away from its box to the box.
            { from: { ...end, left: end.left + was.dx, top: end.top + was.dy }, to: end, velocity: was.velocity },
            Math.max(0, elapsed(was, now)),
            start,
            end,
          )
        : 0;
      // A child already sliding keeps going; only a fresh move waits its stagger step.
      const delay = was ? 0 : move.step * stagger;
      const run = springRun(spring, velocity);
      const animation = child.animate([{ translate: `${move.dx}px ${move.dy}px` }, { translate: "0px 0px" }], {
        duration: run.seconds * 1000 * spring.tempo,
        delay,
        easing: run.easing,
        fill: "backwards",
        composite: "add",
      });
      const entry: Run = { animation, dx: move.dx, dy: move.dy, start: now + delay, delay, velocity, spring };
      runs.set(child, entry);
      animation.finished.then(
        () => {
          if (runs.get(child) === entry) runs.delete(child);
        },
        () => {},
      );
    }
  };

  const mutations = new MutationObserver(change);
  mutations.observe(container, { childList: true });
  record();
  watch();
  return () => {
    mutations.disconnect();
    resize?.disconnect();
    for (const run of runs.values()) run.animation.cancel();
    runs.clear();
  };
}
