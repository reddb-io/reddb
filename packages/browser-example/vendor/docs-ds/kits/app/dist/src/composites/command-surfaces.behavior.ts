import type { DropdownMenuEntry } from "@reddb-io/design-system/base";

/** One top-level menu in an application Menubar. */
export interface MenubarMenu {
  id: string;
  label: string;
  items: readonly DropdownMenuEntry[];
  disabled?: boolean;
}

/** Context menus share the canonical DropdownMenu row contract. */
export type ContextMenuEntry = DropdownMenuEntry;

/** One action or destination in a Toolbar. */
export interface ToolbarItem {
  id: string;
  label: string;
  href?: string;
  disabled?: boolean;
  onselect?: () => void;
}

/** The row policy a Toolbar applies: only a horizontal toolbar collapses; a vertical one stacks (ADR 0053). */
export function toolbarOverflow(
  orientation: "horizontal" | "vertical",
  overflow: "wrap" | "collapse",
): "wrap" | "collapse" {
  return orientation === "horizontal" ? overflow : "wrap";
}

/**
 * Toolbar items that collapsed into More, as DropdownMenu rows: an enabled
 * destination keeps its `href`, an action keeps its `onselect`, and a disabled
 * item stays disabled.
 */
export function toolbarMenuItems(items: readonly ToolbarItem[]): ToolbarMenuItem[] {
  return items.map((item) => ({
    id: item.id,
    label: item.label,
    ...(item.href !== undefined && !item.disabled ? { href: item.href } : {}),
    ...(item.disabled ? { disabled: true } : {}),
    ...(item.onselect !== undefined ? { onselect: item.onselect } : {}),
  }));
}

/** Capture focus before a resize removes the item, then transfer it after rendering. */
export function toolbarFocusAfterCollapse(root: HTMLElement, hidden: readonly string[]): (() => void) | undefined {
  const doc = root.ownerDocument;
  const focused = doc.activeElement;
  if (!focused) return;
  const item = focused.closest<HTMLElement>("[data-overflow-item]");
  const more = root.querySelector<HTMLElement>("[data-overflow-more] button");
  const popupId = more?.getAttribute("aria-controls");
  const losingItem = item && root.contains(item) && hidden.includes(item.dataset.overflowItem!);
  const losingMenu = !hidden.length && more && (more === focused || (popupId && doc.getElementById(popupId)?.contains(focused)));
  if (!losingItem && !losingMenu) return;
  const visibleBefore = new Set(root.querySelectorAll<HTMLElement>("[data-overflow-item]"));
  return () => {
    if (!root.isConnected || (doc.activeElement !== doc.body && doc.activeElement !== focused)) return;
    const items = Array.from(root.querySelectorAll<HTMLElement>("[data-overflow-item]:not(:disabled)"));
    const target = losingItem ? root.querySelector<HTMLElement>("[data-overflow-more] button")
      : items.find(element => !visibleBefore.has(element)) ?? items.at(-1);
    target?.focus();
  };
}

/** A collapsed Toolbar item as a glyph-free DropdownMenu row. */
interface ToolbarMenuItem {
  id: string;
  label: string;
  href?: string;
  disabled?: boolean;
  onselect?: () => void;
}

/** One action or destination revealed by a SpeedDial. */
export type SpeedDialAction = ToolbarItem;
