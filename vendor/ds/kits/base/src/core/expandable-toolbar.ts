import type { BuiltinIconName } from "./icon";

export type ToolbarSide = "left" | "right";
export interface ExpandableToolbarContract {
  /** Accessible name for this set of commands. */
  label: string;
  /** Auto expands towards the larger free side of the parent. */
  direction?: ToolbarSide | "auto";
  /** Overlay covers adjacent content. Push participates in flex layout. */
  mode?: "overlay" | "push";
  /** Outside corners only. Theme uses the design system radius, pill becomes a circle for one button. */
  radius?: "theme" | "square" | "pill";
  /** Keep the first N commands available next to the trigger. */
  visibleActions?: number;
  /** Keep the actions open until dismissed. */
  pinned?: boolean;
  /** Accessible name for the collapsed or preview trigger. */
  pinLabel?: string;
  /** Accessible name for the pinned trigger. */
  collapseLabel?: string;
}

export interface ToolbarAction<Glyph = never> {
  /** Stable identity within the toolbar. */
  id: string;
  /** Accessible name and default tooltip. */
  label: string;
  /** A built-in glyph or a renderer-specific icon. */
  icon: BuiltinIconName | Glyph;
  /** Adjacent actions with different groups get a separator. */
  group?: string;
  /** Override the tooltip, for example to include a shortcut. */
  tooltip?: string;
  /** Set for a toggle command, omit for a regular button. */
  pressed?: boolean;
  /** Keep unavailable commands visible but skip them during navigation. */
  disabled?: boolean;
  /** Run only when activated. */
  run: () => void;
}

export function partitionActions<T>(actions: readonly T[], count: number) {
  const split = Math.max(0, Math.trunc(count));
  return [actions.slice(0, split), actions.slice(split)] as const;
}

/** The trigger sits between fixed and revealed commands. Separators never create new ends. */
export function toolbarLayout(fixed: readonly { group?: string }[], extra: readonly unknown[],
  side: ToolbarSide, open: boolean, mode: ExpandableToolbarContract["mode"]) {
  const slots = fixed.length + Number(extra.length > 0);
  const last = slots + (open ? extra.length : 0) - 1;
  const dividers = fixed.filter((action, i) => i > 0 && action.group !== fixed[i - 1]?.group).length;
  return {
    width: mode === "overlay" ? `calc(var(--toolbar-size) * ${slots} + ${dividers}px)` : undefined,
    cap(index: number): ToolbarSide | "both" | "none" {
      if (index === 0) return last === 0 ? "both" : side === "left" ? "right" : "left";
      return index === last ? side : "none";
    },
  } as const;
}

/** Shared DOM interaction policy. The framework owns rendering and pinned state. */
export function connectToolbar(root: HTMLElement, preview: (open: boolean) => void,
  setPinned: (pinned: boolean) => void, orient: (side: ToolbarSide) => void) {
  const trigger = root.querySelector<HTMLButtonElement>("[data-trigger]")!;
  const parent = root.parentElement!;
  let inside = false, hovered = false, keyboard = false, dismissed = false;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const sync = () => preview(!dismissed && (hovered || keyboard));
  function measure() {
    const bounds = parent.getBoundingClientRect();
    const anchor = trigger.getBoundingClientRect();
    orient(anchor.left - bounds.left >= bounds.right - anchor.right ? "left" : "right");
  }
  function enter(event: PointerEvent) {
    if (event.pointerType === "touch") return;
    clearTimeout(timer);
    measure();
    inside = hovered = true;
    sync();
  }
  function leave() {
    inside = false;
    clearTimeout(timer);
    if (dismissed) {
      hovered = dismissed = false;
      sync();
      return;
    }
    timer = setTimeout(() => { hovered = false; sync(); }, 125);
  }
  function collapse() {
    clearTimeout(timer);
    dismissed = true;
    if (root.contains(document.activeElement)) trigger.focus({ preventScroll: true });
    keyboard = hovered = false;
    dismissed = inside;
    sync();
    if (root.dataset.pinned === "true") setPinned(false);
  }
  function toggle() {
    if (root.dataset.pinned === "true") collapse();
    else {
      measure();
      dismissed = false;
      setPinned(true);
    }
  }
  function pointerDown() { keyboard = false; }
  function focusIn(event: FocusEvent) {
    if (event.target instanceof HTMLElement && event.target.matches(":focus-visible")) {
      measure();
      keyboard = true;
      sync();
    }
  }
  function focusOut(event: FocusEvent) {
    if (event.relatedTarget instanceof Node && root.contains(event.relatedTarget)) return;
    keyboard = false;
    sync();
  }
  function key(event: KeyboardEvent) {
    if (event.defaultPrevented || event.isComposing || root.dataset.open !== "true") return;
    const focused = root.contains(document.activeElement);
    if (event.key === "Escape" && (focused || (hovered && root.dataset.pinned !== "true"))) {
      event.preventDefault();
      collapse();
      return;
    }
    if (!focused || !["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key)) return;
    event.preventDefault();
    keyboard = true;
    sync();
    const buttons = Array.from(root.querySelectorAll<HTMLButtonElement>("button:not(:disabled)"));
    if (root.dataset.direction === "left") buttons.reverse();
    const index = buttons.findIndex(button => button === document.activeElement);
    const next = event.key === "Home" ? 0 : event.key === "End" ? buttons.length - 1
      : (index + (event.key === "ArrowRight" ? 1 : -1) + buttons.length) % buttons.length;
    buttons[next]?.focus();
  }

  measure();
  const observer = typeof ResizeObserver === "undefined" ? undefined : new ResizeObserver(measure);
  observer?.observe(parent);
  const controller = new AbortController();
  const options = { signal: controller.signal };
  root.addEventListener("pointerenter", enter, options);
  root.addEventListener("pointerleave", leave, options);
  root.addEventListener("pointercancel", leave, options);
  root.addEventListener("pointerdown", pointerDown, options);
  root.addEventListener("focusin", focusIn, options);
  root.addEventListener("focusout", focusOut, options);
  trigger.addEventListener("click", toggle, options);
  window.addEventListener("keydown", key, { ...options, capture: true });
  return () => {
    clearTimeout(timer);
    controller.abort();
    observer?.disconnect();
  };
}
