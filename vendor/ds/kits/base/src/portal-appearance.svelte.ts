import { createAttachmentKey } from "svelte/attachments";
import { observePortalAppearance, modalPortalContainer, PORTAL_GAP_FALLBACK } from "./core/portal-appearance";
/** Renderer-owned attachment and state over the portable portal boundary. */
export function portalAppearance(open: () => boolean) {
  let source = $state<HTMLElement>(), attributes = $state<Record<string, string>>({}), container = $state<HTMLElement>(), gap = $state(PORTAL_GAP_FALLBACK);
  const anchor = { [createAttachmentKey()]: (element: HTMLElement) => { source = element; return () => { source = undefined; }; } };
  $effect(() => { if (!open() || !source) return; return observePortalAppearance(source, next => { attributes = next.attributes; container = next.container; gap = next.gap; }); });
  return { anchor, get attributes() { return attributes; }, /** The source region's `gap-md` in pixels. */ get gap() { return gap; }, get container() {
    // Mount directly in the native modal; keep that host while the popup closes.
    return open() && source ? modalPortalContainer(source) : container;
  } };
}
