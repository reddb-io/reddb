/**
 * The sidebar selection glide. When the current destination changes, a
 * short-lived layer carries the current row's selected surface and its ink
 * start edge from the row it left to the new one on the motion level's settle
 * spring, then hands back to the row's own fill and edge, as the Tabs
 * indicator does for a tab's edge.
 *
 * The layer owns geometry and motion only: it copies the new row's computed
 * fill, edge and corners, so it wears whatever the selection language is.
 * It never glides from a row the person cannot see: when the row it left is
 * gone (virtualised away or re-rendered out) or lies outside the scrolling
 * region, the new row takes the selection at once. Calm and reduced motion
 * (settle in 0ms) swap at once too.
 *
 * A destination chosen while the layer is still travelling retargets it from
 * where it is drawn with the speed it had, as the Tabs edge does, so quick
 * changes read as one movement.
 */

import { carriedVelocity, settleSpring, springRun, type SettleSpring } from "@reddb-io/design-system/base/recipes";

/** A box in viewport pixels, as `getBoundingClientRect` reports it. */
export interface SelectionBox {
  left: number;
  top: number;
  width: number;
  height: number;
}

/** The keyframes that carry a box drawn at `to` so it starts over `from`. */
export function selectionGlideKeyframes(from: SelectionBox, to: SelectionBox): Keyframe[] {
  const x = from.left - to.left;
  const y = from.top - to.top;
  const sx = to.width ? from.width / to.width : 1;
  const sy = to.height ? from.height / to.height : 1;
  return [{ transform: `translate(${x}px, ${y}px) scale(${sx}, ${sy})` }, { transform: "none" }];
}

/** Whether `box` shows inside `view`, by at least a pixel each way. */
export function selectionBoxVisible(box: SelectionBox, view: SelectionBox): boolean {
  return (
    box.width > 0 &&
    box.height > 0 &&
    box.left + box.width > view.left + 1 &&
    box.left < view.left + view.width - 1 &&
    box.top + box.height > view.top + 1 &&
    box.top < view.top + view.height - 1
  );
}

/** Milliseconds from a CSS time such as `520ms` or `0.5s`; 0 when absent. */
function cssTime(value: string): number {
  const amount = Number.parseFloat(value);
  if (!Number.isFinite(amount)) return 0;
  return value.trim().endsWith("ms") ? amount : amount * 1000;
}

/** The part of the page `element` is seen through: its nearest scrolling ancestor, or the viewport. */
function viewOf(element: HTMLElement): SelectionBox {
  for (let node = element.parentElement; node; node = node.parentElement) {
    const { overflowX, overflowY } = getComputedStyle(node);
    if (/(auto|scroll|hidden|clip)/.test(`${overflowX} ${overflowY}`)) return node.getBoundingClientRect();
  }
  return { left: 0, top: 0, width: window.innerWidth, height: window.innerHeight };
}

interface Run {
  layer: HTMLElement;
  animation: Animation;
  row: HTMLElement;
  restore: { row: Partial<CSSStyleDeclaration>; root: Partial<CSSStyleDeclaration> };
  /** The boxes it carries the layer between, and the velocity it started with. */
  from: SelectionBox;
  to: SelectionBox;
  velocity: number;
  spring?: SettleSpring;
}

/** Glide options: which rows take part, and which of them is current. */
export interface SelectionGlideOptions {
  /** Selects the rows that carry the selection, within the root. */
  rows: string;
  /** The attribute whose presence marks the current row. Defaults to `aria-current`. */
  current?: string;
}

/**
 * Glides the selected surface of `root`'s rows as the current one changes.
 * Returns a cleanup that stops watching and restores any row it styled.
 */
export function selectionGlide(root: HTMLElement, { rows, current: attribute = "aria-current" }: SelectionGlideOptions): () => void {
  const currentRow = () =>
    [...root.querySelectorAll<HTMLElement>(rows)].find((row) => row.hasAttribute(attribute) && row.getAttribute(attribute) !== "false");
  let current = currentRow();
  let running: Run | undefined;

  const settle = () => {
    if (!running) return;
    Object.assign(running.row.style, running.restore.row);
    Object.assign(root.style, running.restore.root);
    running.layer.remove();
    running = undefined;
  };

  const glide = (from: HTMLElement, to: HTMLElement) => {
    const style = getComputedStyle(root);
    const duration =
      cssTime(style.getPropertyValue("--reddb-motion-settle-duration")) *
      (Number.parseFloat(style.getPropertyValue("--reddb-motion-tempo")) || 1);
    // A glide under way starts from where its layer is now; otherwise from the
    // row it left, while that row is still on the page and in view.
    let start: SelectionBox | undefined = from.isConnected ? from.getBoundingClientRect() : undefined;
    let interrupted: { run: Run; elapsed: number } | undefined;
    if (running) {
      start = running.layer.getBoundingClientRect();
      interrupted = { run: running, elapsed: Number(running.animation.currentTime ?? 0) };
      running.animation.cancel();
      settle();
    }
    if (!start || !selectionBoxVisible(start, viewOf(to)) || !(duration > 0) || typeof to.animate !== "function") return;

    // The layer rides in the root, beneath every row's content, so it passes
    // under the rows between and lands on the surface it hands back to.
    const target = getComputedStyle(to);
    const host = root.getBoundingClientRect();
    const box = to.getBoundingClientRect();
    const edge = Number.parseFloat(target.borderInlineStartWidth) || 0;
    const layer = document.createElement("span");
    layer.setAttribute("aria-hidden", "true");
    layer.dataset.selectionGlide = "";
    Object.assign(layer.style, {
      position: "absolute",
      zIndex: "-1",
      top: `${box.top - host.top - root.clientTop + root.scrollTop}px`,
      left: `${box.left - host.left - root.clientLeft + root.scrollLeft}px`,
      // Content-box sizing: the drawn edge adds to the width.
      width: `${box.width - edge}px`,
      height: `${box.height}px`,
      background: target.backgroundColor,
      borderStyle: "solid",
      borderColor: "transparent",
      borderWidth: "0",
      borderInlineStartWidth: target.borderInlineStartWidth,
      borderInlineStartColor: target.borderInlineStartColor,
      borderRadius: target.borderRadius,
      transformOrigin: "0 0",
      pointerEvents: "none",
    } satisfies Partial<CSSStyleDeclaration>);
    const restore = {
      row: { backgroundColor: to.style.backgroundColor, borderInlineStartColor: to.style.borderInlineStartColor },
      root: { position: root.style.position, isolation: root.style.isolation },
    };
    if (getComputedStyle(root).position === "static") root.style.position = "relative";
    root.style.isolation = "isolate";
    root.append(layer);
    // The row's own fill and edge wait under the layer until it lands.
    to.style.backgroundColor = "transparent";
    to.style.borderInlineStartColor = "transparent";

    const end = layer.getBoundingClientRect();
    const frames = selectionGlideKeyframes(start, end);
    let easing = style.getPropertyValue("--reddb-motion-settle").trim() || "ease-out";
    let length = duration;
    // An interrupted glide keeps the speed it had, on a run of the spring from that velocity.
    const spring = settleSpring(root);
    const velocity =
      spring && interrupted?.run.spring
        ? carriedVelocity(interrupted.run.spring, interrupted.run, interrupted.elapsed, start, end)
        : 0;
    if (spring && velocity !== 0) {
      const run = springRun(spring, velocity);
      easing = run.easing;
      length = run.seconds * 1000 * spring.tempo;
    }
    let animation: Animation;
    try {
      animation = layer.animate(frames, { duration: length, easing });
    } catch {
      animation = layer.animate(frames, { duration: length, easing: "cubic-bezier(0.2, 0, 0, 1)" });
    }
    running = { layer, animation, row: to, restore, from: start, to: end, velocity, spring };
    animation.addEventListener("finish", () => {
      if (running?.animation === animation) settle();
    });
  };

  const observer = new MutationObserver(() => {
    const next = currentRow();
    if (next === current) return;
    const previous = current;
    current = next;
    if (previous && next) glide(previous, next);
    else if (running) {
      running.animation.cancel();
      settle();
    }
  });
  observer.observe(root, { subtree: true, childList: true, attributes: true, attributeFilter: [attribute] });

  return () => {
    observer.disconnect();
    running?.animation.cancel();
    settle();
  };
}
