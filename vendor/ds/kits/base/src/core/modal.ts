/** Native dialog lifecycle shared by every renderer, including nested scroll locks. */
const locks = new WeakMap<Document, { count: number; overflow: string }>();

/** A host shell must yield its shortcuts to events originating in a modal, including shadow DOM. */
export function isEventFromModal(event: Event): boolean {
  const path = event.composedPath();
  const targets = path.length ? path : [event.target];
  return targets.some(target => {
    const element = target as Element | null;
    return element?.nodeType === 1 && typeof element.closest === "function" &&
      element.closest('dialog[open], [role="dialog"][aria-modal="true"], [role="alertdialog"][aria-modal="true"]') !== null;
  });
}
export const modalFocusable = 'button:not([disabled]),a[href],input:not([disabled]),select:not([disabled]),textarea:not([disabled]),[tabindex]:not([tabindex="-1"])';
export interface ModalOptions {
  initialFocus(): "body" | "actions";
  dismissible(): boolean;
  requestOpen(open: boolean): void;
}
/**
 * How long a dialog that has just closed keeps drawing its exit, in ms: its
 * longest transition (the Tokens Layer's presence rules, the settle spring's
 * felt duration × tempo). 0 when nothing transitions (calm, reduced motion, an
 * engine without `overlay`).
 */
export function exitDuration(element: Element): number {
  const style = element.ownerDocument.defaultView?.getComputedStyle(element);
  if (!style) return 0;
  const times = (value: string) => value.split(",").map((part) => {
    const amount = Number.parseFloat(part);
    return Number.isFinite(amount) ? (part.trim().endsWith("ms") ? amount : amount * 1000) : 0;
  });
  const durations = times(style.transitionDuration);
  const delays = times(style.transitionDelay);
  return Math.max(0, ...durations.map((duration, i) => duration + (delays[i % delays.length] ?? 0)));
}

export function createModalController(dialog: HTMLDialogElement, options: ModalOptions) {
  const document = dialog.ownerDocument;
  const activeElement = () => (dialog.getRootNode() as Document | ShadowRoot).activeElement;
  let active = false, returnFocus: HTMLElement | null = null;
  // Nothing waits on an exit: a closed dialog that still draws its exit is
  // inert, so Tab and assistive technology pass it by, until it is gone.
  let exiting: ReturnType<typeof setTimeout> | undefined;
  function settleExit() {
    if (exiting !== undefined) clearTimeout(exiting);
    exiting = undefined;
    dialog.inert = false;
    delete dialog.dataset.exiting;
  }
  function focusables() {
    return [...dialog.querySelectorAll<HTMLElement>(modalFocusable)].filter(element => {
      if (element.tabIndex < 0 || element.matches(':disabled,input[type="hidden"]') ||
          element.closest("[hidden],[inert]") || element.closest("dialog") !== dialog) return false;
      // Responsive layouts may keep both sets of actions in the DOM.
      if (element.checkVisibility) return element.checkVisibility({ visibilityProperty: true });
      const view = document.defaultView;
      if (view?.getComputedStyle(element).visibility === "hidden") return false;
      for (let node: HTMLElement | null = element; node && node !== dialog; node = node.parentElement) {
        if (view?.getComputedStyle(node).display === "none") return false;
      }
      return true;
    });
  }
  function release(close = false) {
    if (!active) return;
    active = false;
    const lock = locks.get(document);
    if (lock && --lock.count === 0) { document.documentElement.style.overflow = lock.overflow; locks.delete(document); }
    if (close && dialog.open) { if (typeof dialog.close === "function") dialog.close(); else dialog.removeAttribute("open"); }
    // However it closed (here, Escape, a `method="dialog"` form), it draws its exit inert.
    const exit = dialog.open ? 0 : exitDuration(dialog);
    if (exit > 0) {
      dialog.inert = true;
      dialog.dataset.exiting = "";
      exiting = setTimeout(settleExit, exit);
    }
    if (returnFocus?.isConnected) returnFocus.focus();
    returnFocus = null;
  }
  function sync(open: boolean) {
    if (open && !active) {
      settleExit();
      const invoker = activeElement();
      returnFocus = invoker instanceof HTMLElement ? invoker : null;
      if (!dialog.open) {
        if (typeof dialog.showModal === "function") dialog.showModal(); else dialog.setAttribute("open", "");
      }
      active = true;
      const lock = locks.get(document) ?? { count: 0, overflow: document.documentElement.style.overflow };
      lock.count++; locks.set(document, lock); document.documentElement.style.overflow = "hidden";
      const region = dialog.querySelector<HTMLElement>(options.initialFocus() === "actions" ? "[data-dialog-actions]" : "[data-dialog-body]");
      const nodes = focusables();
      (nodes.find(element => region?.contains(element)) ?? nodes[0] ?? dialog).focus();
    } else if (!open && active) {
      release(true);
    }
  }
  function keydown(event: KeyboardEvent) {
    if (event.target instanceof Element && event.target.closest("dialog") !== dialog) return;
    if (event.defaultPrevented || event.key !== "Tab") return;
    if (event.target instanceof Element && event.target.closest("[data-ds-focus-scope]")) return;
    const nodes = focusables(), first = nodes[0], last = nodes.at(-1);
    if (!first || !last) { event.preventDefault(); dialog.focus(); }
    else if (event.shiftKey && activeElement() === first) { event.preventDefault(); last.focus(); }
    else if (!event.shiftKey && activeElement() === last) { event.preventDefault(); first.focus(); }
  }
  // Managed popups arbitrate Escape on Document. Listen after them at Window
  // so one key dismisses only the innermost active layer, including portals.
  function escape(event: KeyboardEvent) {
    if (!active || event.defaultPrevented || event.key !== "Escape" || !event.composedPath().some(target => target instanceof Element && target.closest("dialog") === dialog)) return;
    event.preventDefault(); event.stopPropagation(); options.requestOpen(false);
  }
  function click(event: MouseEvent) {
    if (!options.dismissible() || event.target !== dialog) return;
    const box = dialog.getBoundingClientRect();
    if (event.clientX < box.left || event.clientX > box.right || event.clientY < box.top || event.clientY > box.bottom) options.requestOpen(false);
  }
  function cancel(event: Event) { event.preventDefault(); options.requestOpen(false); }
  function closed() { if (active && !dialog.open) { release(); options.requestOpen(false); } }
  document.defaultView?.addEventListener("keydown", escape);
  dialog.addEventListener("keydown", keydown); dialog.addEventListener("click", click); dialog.addEventListener("cancel", cancel); dialog.addEventListener("close", closed);
  return { sync, destroy() { release(true); settleExit(); document.defaultView?.removeEventListener("keydown", escape); dialog.removeEventListener("keydown", keydown); dialog.removeEventListener("click", click); dialog.removeEventListener("cancel", cancel); dialog.removeEventListener("close", closed); } };
}
