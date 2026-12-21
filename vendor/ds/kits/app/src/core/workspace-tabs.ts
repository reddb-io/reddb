export interface WorkspaceTab {
  /** Stable application-owned identity. */
  id: string;
  /** Visible tab name. */
  label: string;
  /** Native destination. NavigationScope may intercept owned, unmodified clicks. */
  href?: string;
  /** Whether the application accepts close requests. */
  closable?: boolean;
  /** Caller-observed unsaved changes, independent of execution. */
  dirty?: boolean;
  /** Caller-observed operation in progress. */
  busy?: boolean;
  /** Prevent selection and closing. */
  disabled?: boolean;
}
/** The tab row's sizes, from its Component Spec. */
export type WorkspaceTabsSize = "xs" | "sm" | "md" | "lg";
/**
 * The Button size of a tab's close cell and the new-document action: a step below the
 * tab, so the button and the cell's 2px rail fit in the row.
 */
export function workspaceTabsControlSize(size: WorkspaceTabsSize = "md"): "2xs" | "xs" | "sm" | "md" {
  return ({ xs: "2xs", sm: "xs", md: "sm", lg: "md" } as const)[size];
}
export function workspaceTabs(
  items: readonly WorkspaceTab[],
): readonly WorkspaceTab[] {
  const ids = new Set<string>();
  for (const item of items) {
    if (!item.id.trim() || ids.has(item.id))
      throw new Error("WorkspaceTabs requires unique non-empty ids.");
    ids.add(item.id);
  }
  return items;
}
export function workspaceSelection(
  items: readonly WorkspaceTab[],
  selected?: string | null,
): string {
  return (
    items.find((item) => item.id === selected && !item.disabled)?.id ??
    items.find((item) => !item.disabled)?.id ??
    ""
  );
}
/** Restore focus only when removing the workspace control that owned it. */
export function mountWorkspaceFocus(root: HTMLElement) {
  let focused: string | null = null;
  const remember = (event: FocusEvent) => {
    focused =
      (event.target as HTMLElement).closest<HTMLElement>(
        "[data-workspace-item]",
      )?.dataset.workspaceItem ?? null;
  };
  root.addEventListener("focusin", remember);
  return {
    sync(items: readonly WorkspaceTab[], selected: string) {
      if (
        !focused ||
        items.some((item) => item.id === focused && !item.disabled)
      )
        return;
      focused = null;
      const active = (root.getRootNode() as Document | ShadowRoot).activeElement;
      if (
        !active ||
        active === root.ownerDocument.body ||
        root.contains(active)
      ) {
        [...root.querySelectorAll<HTMLElement>('[role="tab"]')]
          .find((item) => item.dataset.workspaceTab === selected)
          ?.focus();
      }
    },
    destroy() {
      root.removeEventListener("focusin", remember);
    },
  };
}
