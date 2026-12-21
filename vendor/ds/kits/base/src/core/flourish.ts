// Flourishes: the small things expressive and playful add in place, in answer
// to a user action (packages/tokens/src/motion.ts). Each has an amount token
// that is 0 at calm, at tactile and under reduced motion, and none plays on
// first render: a component wires them to its own user events, or observes
// changes only after it mounts. Framework-independent, so the Svelte and React
// components share it; GPUI mirrors the same tokens.

import { computeSparks, type SparkColorSlot } from "./celebration";

/** Each flourish and the token holding its amount. */
export const FLOURISHES = {
  /** A released Button or Card springs past its size, then settles on the pop spring. */
  release: "--reddb-motion-release-overshoot",
  /** A Checkbox, Radio or Switch mark rocks each way once. */
  wiggle: "--reddb-motion-wiggle",
  /** A newly selected Tab or ToggleGroup item dims and brightens back once. */
  blink: "--reddb-motion-blink",
  /** A Badge's box pops when its count or label changes. */
  jump: "--reddb-motion-jump",
} as const;
export type Flourish = keyof typeof FLOURISHES;

function reducedMotion(): boolean {
  return typeof matchMedia === "function" && matchMedia("(prefers-reduced-motion: reduce)").matches;
}

/** A motion token's amount where `node` is: 0 when absent, at a level without it, or under reduced motion. */
export function flourishAmount(node: Element, property: string): number {
  if (typeof getComputedStyle !== "function" || reducedMotion()) return 0;
  const amount = Number.parseFloat(getComputedStyle(node).getPropertyValue(property));
  return Number.isFinite(amount) ? amount : 0;
}

const runs = new WeakMap<Element, number>();

/**
 * Plays `name` once on `node` (its `data-flourish` rule in tokens.css), from
 * the first frame if one is still playing. Nothing happens, and it returns
 * false, where the level's amount is 0.
 */
export function flourish(node: Element, name: Flourish): boolean {
  if (!flourishAmount(node, FLOURISHES[name])) return false;
  const run = (runs.get(node) ?? 0) + 1;
  runs.set(node, run);
  node.removeAttribute("data-flourish");
  // Reading layout restarts a flourish still playing instead of letting it run on.
  void node.getBoundingClientRect();
  node.setAttribute("data-flourish", name);
  // A run replaced by a restart is cancelled and never ends: only the last
  // run's end clears the attribute.
  const done = (event: Event) => {
    if (event.target !== node || !(event as AnimationEvent).animationName?.startsWith("reddb-flourish")) return;
    node.removeEventListener("animationend", done);
    if (runs.get(node) === run) node.removeAttribute("data-flourish");
  };
  node.addEventListener("animationend", done);
  return true;
}

const INTERACTIVE = 'a[href], button, input, select, textarea, summary, label, [role="button"], [role="link"], [tabindex]:not([tabindex="-1"])';

/**
 * Release overshoot: a press released on `node` springs it past its size and
 * back on the pop spring. A press that starts on a control inside `node` (a
 * Button in a Card) is that control's own. Tabs, toggles and menu items keep
 * still: they answer with a blink or nothing.
 */
export function releaseFlourish(node: HTMLElement): () => void {
  let pressed = false;
  const down = (event: PointerEvent) => {
    const control = (event.target as Element | null)?.closest?.(INTERACTIVE);
    pressed = event.button === 0 && (!control || control === node || !node.contains(control))
      && !node.matches('[role="tab"], [aria-pressed], [role^="menuitem"], [role="option"]');
  };
  const up = () => {
    if (pressed) flourish(node, "release");
    pressed = false;
  };
  const cancel = () => {
    pressed = false;
  };
  node.addEventListener("pointerdown", down);
  node.addEventListener("pointerup", up);
  node.addEventListener("pointercancel", cancel);
  node.addEventListener("pointerleave", cancel);
  return () => {
    node.removeEventListener("pointerdown", down);
    node.removeEventListener("pointerup", up);
    node.removeEventListener("pointercancel", cancel);
    node.removeEventListener("pointerleave", cancel);
  };
}

/** Wiggle: a Checkbox, Radio or Switch the user just changed rocks its mark (the drawn control, or the switch itself). */
export function wiggleChoice(input: HTMLInputElement): boolean {
  return flourish(input.closest("[data-choice-control]") ?? input, "wiggle");
}

/**
 * Blink: the item of `list` matching `selected` blinks when it becomes the
 * selection right after the user pointed or typed in the list. A selection
 * set by the caller (a route, a reset) or present at mount does not blink.
 * Items of a nested list are skipped.
 */
export function blinkOnSelect(list: HTMLElement, selected: string): () => void {
  if (typeof MutationObserver === "undefined") return () => {};
  const lists = '[role="tablist"], [role="group"], [role="radiogroup"]';
  const own = () => [...list.querySelectorAll<HTMLElement>(selected)].find(
    (item) => !list.matches(lists) || item.parentElement?.closest(lists) === list,
  );
  let userAt = -Infinity;
  const mark = () => {
    userAt = performance.now();
  };
  let current = own();
  const observer = new MutationObserver(() => {
    const next = own();
    if (next && next !== current && performance.now() - userAt < 1000) flourish(next, "blink");
    current = next;
  });
  observer.observe(list, { subtree: true, attributes: true, attributeFilter: ["aria-selected", "aria-pressed", "aria-checked", "data-state"] });
  list.addEventListener("pointerdown", mark, true);
  list.addEventListener("keydown", mark, true);
  return () => {
    observer.disconnect();
    list.removeEventListener("pointerdown", mark, true);
    list.removeEventListener("keydown", mark, true);
  };
}

/** Badge jump: `node`'s box pops when its text changes after mount; the text itself does not move. */
export function jumpOnChange(node: HTMLElement): () => void {
  if (typeof MutationObserver === "undefined") return () => {};
  let text = node.textContent;
  const observer = new MutationObserver(() => {
    if (node.textContent === text) return;
    text = node.textContent;
    flourish(node, "jump");
  });
  observer.observe(node, { subtree: true, childList: true, characterData: true });
  return () => observer.disconnect();
}

/** The theme role each spark slot paints with, read where the burst fires. */
const SPARK_COLORS: Record<SparkColorSlot, string> = {
  primary: "--reddb-color-primary",
  success: "--reddb-color-feedback-success-fill",
  info: "--reddb-color-feedback-info-fill",
  warning: "--reddb-color-feedback-warning-fill",
};

/**
 * Success burst: the Celebration sparks fly from `node`'s centre, from the
 * level's particle budget (`--reddb-motion-celebration-particles` × the
 * spark share). They paint in a fixed layer that takes no pointer and leaves
 * when the last spark lands, so a Button that clips its sheen does not clip
 * them. Returns the number of sparks; 0 where the level has no burst.
 */
export function successBurst(node: HTMLElement, seed = 1): number {
  if (!flourishAmount(node, "--reddb-motion-success-burst")) return 0;
  const sparks = computeSparks({ intensity: "spark", seed, budget: flourishAmount(node, "--reddb-motion-celebration-particles") });
  if (!sparks.length) return 0;
  const style = getComputedStyle(node);
  const box = node.getBoundingClientRect();
  const layer = node.ownerDocument.createElement("span");
  layer.setAttribute("aria-hidden", "true");
  layer.setAttribute("data-celebration-overlay", "");
  layer.setAttribute("data-success-burst", "");
  layer.style.cssText = `position:fixed;left:${box.left + box.width / 2}px;top:${box.top + box.height / 2}px;width:0;height:0;pointer-events:none;z-index:2147483647;`;
  let longest = 0;
  for (const spark of sparks) {
    const dot = node.ownerDocument.createElement("span");
    dot.setAttribute("data-celebration-spark", "");
    const color = style.getPropertyValue(SPARK_COLORS[spark.color]).trim() || "currentColor";
    dot.style.cssText = `position:absolute;left:0;top:0;width:${spark.size}px;height:${spark.size}px;border-radius:9999px;pointer-events:none;background:${color};--reddb-spark-tx:${spark.dx}px;--reddb-spark-ty:${spark.dy}px;animation:reddb-spark-fly ${spark.durationMs}ms var(--reddb-easing-emphasized,cubic-bezier(0.2,0,0,1)) ${spark.delayMs}ms 1 both;`;
    layer.append(dot);
    longest = Math.max(longest, spark.delayMs + spark.durationMs);
  }
  (node.closest("dialog[open]") ?? node.ownerDocument.body).append(layer);
  setTimeout(() => layer.remove(), longest + 50);
  return sparks.length;
}
