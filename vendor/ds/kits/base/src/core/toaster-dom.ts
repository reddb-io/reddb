// The DOM half of the Toaster (ADR 0056), shared by both adapters: where the
// region lives, and when its timers pause.

/**
 * The element the region belongs in: the topmost open modal dialog, else the
 * body. A modal `<dialog>` makes everything outside it inert (ADR 0017), so a
 * toast with an action must move inside it to stay reachable.
 */
export function toasterHost(doc: Document = document): HTMLElement {
  const modals = [...doc.querySelectorAll<HTMLDialogElement>("dialog[open]")].filter((dialog) => {
    try {
      return dialog.matches(":modal");
    } catch {
      return false;
    }
  });
  return modals.at(-1) ?? doc.body;
}

/** Call `onchange` with the region's host now and whenever a modal opens or closes. Returns the teardown. */
export function watchToasterHost(doc: Document, onchange: (host: HTMLElement) => void): () => void {
  let current: HTMLElement | undefined;
  const place = () => {
    const host = toasterHost(doc);
    if (host !== current) {
      current = host;
      onchange(host);
    }
  };
  place();
  const observer = new MutationObserver(place);
  observer.observe(doc.body, { subtree: true, attributes: true, attributeFilter: ["open"], childList: true });
  return () => observer.disconnect();
}

/** Pause the queue while a person reads or acts: hover, focus inside, or a blurred window. Returns the teardown. */
export function watchToasterAttention(region: HTMLElement, pause: () => void, resume: () => void): () => void {
  const view = region.ownerDocument.defaultView;
  let hovered = false;
  let focused = false;
  let blurred = false;
  const sync = () => (hovered || focused || blurred ? pause() : resume());
  const enter = () => { hovered = true; sync(); };
  const leave = () => { hovered = false; sync(); };
  const focusIn = () => { focused = true; sync(); };
  const focusOut = (event: FocusEvent) => {
    if (!region.contains(event.relatedTarget as Node | null)) { focused = false; sync(); }
  };
  const windowBlur = () => { blurred = true; sync(); };
  const windowFocus = () => { blurred = false; sync(); };
  region.addEventListener("pointerenter", enter);
  region.addEventListener("pointerleave", leave);
  region.addEventListener("focusin", focusIn);
  region.addEventListener("focusout", focusOut);
  view?.addEventListener("blur", windowBlur);
  view?.addEventListener("focus", windowFocus);
  return () => {
    region.removeEventListener("pointerenter", enter);
    region.removeEventListener("pointerleave", leave);
    region.removeEventListener("focusin", focusIn);
    region.removeEventListener("focusout", focusOut);
    view?.removeEventListener("blur", windowBlur);
    view?.removeEventListener("focus", windowFocus);
  };
}

/** Both, for an adapter that may move its own region (Svelte): keep it in its host and pause on attention. */
export function connectToaster(region: HTMLElement, pause: () => void, resume: () => void): () => void {
  const stopHost = watchToasterHost(region.ownerDocument, (host) => {
    if (region.parentElement !== host) host.append(region);
  });
  const stopAttention = watchToasterAttention(region, pause, resume);
  return () => {
    stopHost();
    stopAttention();
  };
}
