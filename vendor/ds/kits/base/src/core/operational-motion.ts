import { calmScope, watchMotion } from "./motion-preference";
import { morphPresentation } from "./morph";

/** Native visibility/motion observation with adapter-owned cleanup. */
export function observeActivity(
  element: Element,
  change: (allowed: boolean) => void,
) {
  const doc = element.ownerDocument,
    win = doc.defaultView;
  if (!win) {
    change(false);
    return () => {};
  }
  let reduced = false;
  const bounds = element.getBoundingClientRect();
  let inView =
    typeof win.IntersectionObserver !== "function" ||
    (bounds.width > 0 &&
      bounds.height > 0 &&
      bounds.bottom >= 0 &&
      bounds.right >= 0 &&
      bounds.top <= win.innerHeight &&
      bounds.left <= win.innerWidth);
  const update = () => change(inView && !doc.hidden && !reduced);
  const observer =
    typeof win.IntersectionObserver === "function"
      ? new win.IntersectionObserver((entries) => {
          inView = entries.some((e) => e.isIntersecting);
          update();
        })
      : undefined;
  observer?.observe(element);
  doc.addEventListener("visibilitychange", update);
  const stopMotion = watchMotion(element, (next) => {
    reduced = next;
    update();
  });
  return () => {
    observer?.disconnect();
    doc.removeEventListener("visibilitychange", update);
    stopMotion();
  };
}
/** Semantics update immediately; only paint receives an optional fade. */
export function valuePresentation(element: HTMLElement) {
  let key: unknown,
    initial = true,
    animation: Animation | undefined,
    allowed = false;
  const stop = observeActivity(element, (next) => {
    allowed = next;
    if (!next) animation?.cancel();
  });
  return {
    update(next: unknown, enabled: boolean) {
      const changed = !initial && key !== next;
      initial = false;
      key = next;
      animation?.cancel();
      if (changed && enabled && allowed)
        animation = element.animate?.([{ opacity: 0.45 }, { opacity: 1 }], {
          duration: 180,
          easing: "ease-out",
        });
    },
    destroy() {
      animation?.cancel();
      stop();
    },
  };
}
/**
 * A committed transfer presents as a morph: the destination is drawn out of
 * the source on the settle spring (see `morphPresentation`). Neither element's
 * semantics or focus change; `duration` times it only where the theme ships no
 * spring physics. It stops when the source leaves the screen or the page.
 */
export function transferPresentation(
  host: HTMLElement,
  fromId: string,
  toId: string,
  duration: number,
) {
  const doc = host.ownerDocument,
    from = doc.getElementById(fromId),
    to = doc.getElementById(toId);
  if (!from || !to || calmScope(host)) return () => {};
  const morph = morphPresentation(to, from, Number.isFinite(duration) ? duration : 400);
  const watch = observeActivity(from, (allowed) => {
    if (!allowed) morph();
  });
  return () => {
    watch();
    morph();
  };
}