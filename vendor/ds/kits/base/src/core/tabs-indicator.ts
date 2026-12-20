/**
 * The Tabs indicator slide. When the active tab changes, a short-lived bar
 * carries the active edge from the tab it left to the new one on the motion
 * level's settle spring (overshooting a little at expressive and playful),
 * then hands back to the trigger's own edge.
 *
 * The bar owns geometry and motion only. The resting edge and its colour stay
 * on the trigger's classes; the bar copies the new tab's computed edge colour,
 * so it follows whatever role the active tab wears. Calm and reduced motion
 * (settle in 0ms) and tabs without an edge (`text`) skip it.
 *
 * A tab chosen while the edge is still travelling retargets it from where it
 * is drawn with the speed it had (`spring-retarget.ts`), so quick changes read
 * as one movement.
 */

import { carriedVelocity, settleSpring, springRun, type SettleSpring } from "./spring-retarget";

/** A box in viewport pixels, as `getBoundingClientRect` reports it. */
export interface TabsEdgeBox {
  left: number;
  top: number;
  width: number;
  height: number;
}

/** The keyframes that carry an edge drawn at `to` so it starts over `from`. */
export function tabsIndicatorKeyframes(from: TabsEdgeBox, to: TabsEdgeBox): Keyframe[] {
  const x = from.left - to.left;
  const y = from.top - to.top;
  const sx = to.width ? from.width / to.width : 1;
  const sy = to.height ? from.height / to.height : 1;
  return [{ transform: `translate(${x}px, ${y}px) scale(${sx}, ${sy})` }, { transform: "none" }];
}

/** Milliseconds from a CSS time such as `520ms` or `0.5s`; 0 when absent. */
function cssTime(value: string): number {
  const amount = Number.parseFloat(value);
  if (!Number.isFinite(amount)) return 0;
  return value.trim().endsWith("ms") ? amount : amount * 1000;
}

/** A tab's active edge: which side it is drawn on, how thick, in what colour. */
interface Edge {
  vertical: boolean;
  rtl: boolean;
  width: number;
  color: string;
  /** The inline style property that paints the trigger's own edge. */
  property: "borderBottomColor" | "borderInlineEndColor";
}

/** The edge `tab` draws when active, or `undefined` when it draws none (`text`). */
function edgeOf(tab: HTMLElement, vertical: boolean): Edge | undefined {
  const style = getComputedStyle(tab);
  const width = Number.parseFloat(vertical ? style.borderInlineEndWidth : style.borderBottomWidth);
  if (!(width > 0)) return undefined;
  return {
    vertical,
    rtl: style.direction === "rtl",
    width,
    color: vertical ? style.borderInlineEndColor : style.borderBottomColor,
    property: vertical ? "borderInlineEndColor" : "borderBottomColor",
  };
}

/** Where `tab` paints an edge like `edge`, in viewport pixels. */
function edgeBox(tab: HTMLElement, edge: Edge): TabsEdgeBox {
  const at = tab.getBoundingClientRect();
  if (!edge.vertical) return { left: at.left, top: at.bottom - edge.width, width: at.width, height: edge.width };
  return { left: edge.rtl ? at.left : at.right - edge.width, top: at.top, width: edge.width, height: at.height };
}

/** The list's own active tab, skipping tabs of a nested Tabs. */
function activeTab(list: HTMLElement): HTMLElement | undefined {
  return [...list.querySelectorAll<HTMLElement>('[role="tab"][aria-selected="true"]')].find(
    (tab) => tab.closest('[role="tablist"]') === list,
  );
}

interface Run {
  bar: HTMLElement;
  animation: Animation;
  tab: HTMLElement;
  edge: Edge;
  positioned: boolean;
  /** The boxes it carries the edge between, and the velocity it started with. */
  from: TabsEdgeBox;
  to: TabsEdgeBox;
  velocity: number;
  spring?: SettleSpring;
}

/**
 * Slides the active edge of `list` between tabs as the selection changes.
 * Returns a cleanup that stops watching and restores any edge it hid.
 */
export function tabsIndicator(list: HTMLElement): () => void {
  let current = activeTab(list);
  let running: Run | undefined;

  const settle = () => {
    if (!running) return;
    running.tab.style[running.edge.property] = "";
    if (running.positioned) running.tab.style.position = "";
    running.bar.remove();
    running = undefined;
  };

  const slide = (from: HTMLElement, to: HTMLElement) => {
    const style = getComputedStyle(list);
    const duration =
      cssTime(style.getPropertyValue("--reddb-motion-settle-duration")) *
      (Number.parseFloat(style.getPropertyValue("--reddb-motion-tempo")) || 1);
    const edge = edgeOf(to, list.getAttribute("aria-orientation") === "vertical");
    // A slide that is under way starts from where its bar is now.
    let start: TabsEdgeBox | undefined = edge && edgeBox(from, edge);
    let interrupted: { run: Run; elapsed: number } | undefined;
    if (running) {
      start = running.bar.getBoundingClientRect();
      interrupted = { run: running, elapsed: Number(running.animation.currentTime ?? 0) };
      running.animation.cancel();
      settle();
    }
    if (!edge || !start || !(duration > 0) || typeof list.animate !== "function") return;

    // The bar rides inside the new tab, so it follows the tab's own hover lift
    // and press, and lands exactly on the edge it hands back to.
    const bar = document.createElement("div");
    bar.setAttribute("aria-hidden", "true");
    bar.dataset.tabsIndicator = "";
    Object.assign(
      bar.style,
      edge.vertical
        ? { top: `${-to.clientTop}px`, height: `${to.offsetHeight}px`, width: `${edge.width}px`, [edge.rtl ? "right" : "left"]: "100%" }
        : { left: `${-to.clientLeft}px`, width: `${to.offsetWidth}px`, top: "100%", height: `${edge.width}px` },
      { position: "absolute", background: edge.color, transformOrigin: "0 0", pointerEvents: "none" },
    );
    const positioned = getComputedStyle(to).position === "static";
    if (positioned) to.style.position = "relative";
    to.append(bar);
    to.style[edge.property] = "transparent";

    const end = bar.getBoundingClientRect();
    const frames = tabsIndicatorKeyframes(start, end);
    let easing = style.getPropertyValue("--reddb-motion-settle").trim() || "ease-out";
    let length = duration;
    // An interrupted slide keeps the speed it had, on a run of the spring from that velocity.
    const spring = settleSpring(list);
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
      animation = bar.animate(frames, { duration: length, easing });
    } catch {
      animation = bar.animate(frames, { duration: length, easing: "cubic-bezier(0.2, 0, 0, 1)" });
    }
    running = { bar, animation, tab: to, edge, positioned, from: start, to: end, velocity, spring };
    animation.addEventListener("finish", () => {
      if (running?.animation === animation) settle();
    });
  };

  const observer = new MutationObserver(() => {
    const next = activeTab(list);
    if (!next || next === current) return;
    const previous = current;
    current = next;
    if (previous?.isConnected) slide(previous, next);
  });
  observer.observe(list, { subtree: true, attributes: true, attributeFilter: ["aria-selected"] });

  return () => {
    observer.disconnect();
    running?.animation.cancel();
    settle();
  };
}
