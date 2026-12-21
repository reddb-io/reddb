/** Resolve before the first popup render so native modal portals never mount on body first. */
export function modalPortalContainer(source: HTMLElement): HTMLElement | undefined {
  return source.closest<HTMLDialogElement>("dialog[open]") ?? undefined;
}
/** The comfortable `gap-md`, used until the source's region can be measured. */
export const PORTAL_GAP_FALLBACK = 8;
/**
 * The source region's `gap-md` in pixels: the distance an anchored overlay keeps
 * from its trigger, so it follows the trigger's Density as GPUI's overlays do.
 */
export function regionGap(source: HTMLElement): number {
  const probe = source.ownerDocument.createElement("span");
  probe.style.cssText = "position:absolute;visibility:hidden;pointer-events:none;inline-size:var(--reddb-spatial-gap-md);block-size:0;padding:0;border:0";
  source.append(probe);
  const gap = probe.getBoundingClientRect().width;
  probe.remove();
  return gap > 0 ? gap : PORTAL_GAP_FALLBACK;
}
/** The portal retains its source's independent appearance axes, `gap-md` and native modal boundary. */
export function observePortalAppearance(source: HTMLElement, changed: (state: { attributes: Record<string, string>; container: HTMLElement | undefined; gap: number }) => void) {
  const keys = ["data-theme", "data-color-scheme", "data-density", "data-motion"];
  const read = () => changed({
    attributes: Object.fromEntries(keys.flatMap(key => { const value = source.closest(`[${key}]`)?.getAttribute(key); return value == null ? [] : [[key, value]]; })),
    container: modalPortalContainer(source),
    gap: regionGap(source),
  });
  read(); const observer = new MutationObserver(read);
  for (let node: HTMLElement | null = source; node; node = node.parentElement) observer.observe(node, { attributes: true, attributeFilter: [...keys, "open"] });
  return () => observer.disconnect();
}
