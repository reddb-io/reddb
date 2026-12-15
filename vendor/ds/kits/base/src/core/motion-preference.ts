/** A local opt-out can quiet a subtree. A system preference always wins. */
export const REDUCED_MOTION_QUERY = "(prefers-reduced-motion: reduce)";

export function watchMediaPreference(media: MediaQueryList | undefined, update: () => void) {
  if (media?.addEventListener) {
    media.addEventListener("change", update);
    return () => media.removeEventListener?.("change", update);
  }
  media?.addListener?.(update);
  return () => media?.removeListener?.(update);
}

export function calmScope(element: Element): boolean {
  return element.closest("[data-motion]")?.getAttribute("data-motion") === "calm";
}

/** Observe only this control's ancestry. No document-wide subtree subscription. */
export function watchMotion(element: Element, change: (reduced: boolean) => void) {
  const view = element.ownerDocument.defaultView;
  const media = view?.matchMedia?.(REDUCED_MOTION_QUERY);
  let previous: boolean | undefined;
  const sync = () => {
    const next = Boolean(media?.matches) || calmScope(element);
    if (previous === next) return;
    previous = next;
    change(next);
  };
  const unlisten = watchMediaPreference(media, sync);
  const observer = view?.MutationObserver && new view.MutationObserver(sync);
  for (let node: Element | null = element; node; node = node.parentElement) {
    observer?.observe(node, { attributes: true, attributeFilter: ["data-motion"] });
  }
  sync();
  return () => {
    unlisten();
    observer?.disconnect();
  };
}
