/**
 * The Tabs panel following the selection edge. When the active tab changes,
 * the newly shown panel enters from the side the edge moved toward,
 * `TABS_PANEL_SHIFT` away and at `TABS_PANEL_FADE` opacity, and settles in
 * place on the motion level's settle spring. Only its paint moves (transform
 * and opacity), never its layout box.
 *
 * The snappy spring (Tactile) settles flush, never past its place; the
 * bouncier springs overshoot a little, as they do elsewhere. A switch made
 * mid-slide starts from what is drawn at that moment, so quick switches never
 * stack offsets or leave a panel half-faded. Calm and reduced motion (settle
 * in 0ms) swap at once. GPUI's `settle_panel` follows the same rule.
 */

/** How far, in pixels, a panel starts from its place along the list's axis. */
export const TABS_PANEL_SHIFT = 8;
/** The opacity a panel starts from at most. */
export const TABS_PANEL_FADE = 0.6;

/** A panel as drawn: its offset along the list's axis and its opacity. */
export interface TabsPanelDrawn {
  offset: number;
  opacity: number;
}

/**
 * Where a panel starts when the selection moves toward `direction` (1 forward,
 * -1 back), given what is drawn now: one shift toward the new tab from there,
 * never more than one shift, and never brighter than the fade.
 */
export function tabsPanelStart(drawn: TabsPanelDrawn, direction: number): TabsPanelDrawn {
  const offset = Math.min(TABS_PANEL_SHIFT, Math.max(-TABS_PANEL_SHIFT, drawn.offset + Math.sign(direction) * TABS_PANEL_SHIFT));
  return { offset, opacity: Math.min(drawn.opacity, TABS_PANEL_FADE) };
}

/** What `start` draws once the easing has covered `progress` of the way, 0 to 1 (or past it). */
export function tabsPanelAt(start: TabsPanelDrawn, progress: number): TabsPanelDrawn {
  const remaining = 1 - progress;
  return { offset: start.offset * remaining, opacity: Math.min(1, Math.max(0, 1 - (1 - start.opacity) * remaining)) };
}

/** A CSS `linear()` easing with every stop held at or below 1, so it settles flush. */
export function settleFlush(easing: string): string {
  const match = /^linear\((.*)\)$/s.exec(easing.trim());
  if (!match) return easing;
  const stops = match[1]!.split(",").map((stop) => stop.trim().replace(/^-?[\d.]+(?:e-?\d+)?/, (value) => String(Math.min(1, Number(value)))));
  return `linear(${stops.join(", ")})`;
}

/** Milliseconds from a CSS time such as `520ms` or `0.5s`; 0 when absent. */
function cssTime(value: string): number {
  const amount = Number.parseFloat(value);
  if (!Number.isFinite(amount)) return 0;
  return value.trim().endsWith("ms") ? amount : amount * 1000;
}

/** The list's own active tab, skipping tabs of a nested Tabs. */
function activeTab(list: HTMLElement): HTMLElement | undefined {
  return [...list.querySelectorAll<HTMLElement>('[role="tab"][aria-selected="true"]')].find(
    (tab) => tab.closest('[role="tablist"]') === list,
  );
}

interface Run {
  animation: Animation;
  start: TabsPanelDrawn;
}

/**
 * Moves the panel of `list`'s active tab as the selection changes. `panelOf`
 * finds the panel a tab shows. Returns a cleanup that stops watching.
 */
export function tabsPanelMotion(list: HTMLElement, panelOf: (tab: HTMLElement) => HTMLElement | undefined): () => void {
  let current = activeTab(list);
  let running: Run | undefined;

  /** What the running panel draws now, or the resting panel. */
  const drawn = (): TabsPanelDrawn => {
    if (!running || running.animation.playState === "finished") return { offset: 0, opacity: 1 };
    const progress = running.animation.effect?.getComputedTiming().progress;
    return tabsPanelAt(running.start, progress ?? 1);
  };

  const follow = (from: HTMLElement, to: HTMLElement) => {
    const style = getComputedStyle(list);
    const duration =
      cssTime(style.getPropertyValue("--reddb-motion-settle-duration")) *
      (Number.parseFloat(style.getPropertyValue("--reddb-motion-tempo")) || 1);
    const vertical = list.getAttribute("aria-orientation") === "vertical";
    const was = from.getBoundingClientRect(), now = to.getBoundingClientRect();
    // Toward the new tab on screen (so right-to-left reads right); at one position, by order.
    const tabs = [...list.querySelectorAll<HTMLElement>('[role="tab"]')];
    const direction = Math.sign(vertical ? now.top - was.top : now.left - was.left) || Math.sign(tabs.indexOf(to) - tabs.indexOf(from));
    const start = tabsPanelStart(drawn(), direction);
    running?.animation.cancel();
    running = undefined;
    const panel = panelOf(to);
    if (!panel || !direction || !(duration > 0) || typeof panel.animate !== "function") return;

    const settle = style.getPropertyValue("--reddb-motion-settle").trim();
    const snappy = style.getPropertyValue("--reddb-spring-snappy").trim();
    const easing = settle === snappy ? settleFlush(settle) : settle || "ease-out";
    const axis = vertical ? "translateY" : "translateX";
    const frames = [{ transform: `${axis}(${start.offset}px)`, opacity: start.opacity }, { transform: "none", opacity: 1 }];
    let animation: Animation;
    try {
      animation = panel.animate(frames, { duration, easing });
    } catch {
      animation = panel.animate(frames, { duration, easing: "cubic-bezier(0.2, 0, 0, 1)" });
    }
    running = { animation, start };
    animation.addEventListener("finish", () => {
      if (running?.animation === animation) running = undefined;
    });
  };

  const observer = new MutationObserver(() => {
    const next = activeTab(list);
    if (!next || next === current) return;
    const previous = current;
    current = next;
    if (previous?.isConnected) follow(previous, next);
  });
  observer.observe(list, { subtree: true, attributes: true, attributeFilter: ["aria-selected"] });

  return () => {
    observer.disconnect();
    running?.animation.cancel();
    running = undefined;
  };
}
