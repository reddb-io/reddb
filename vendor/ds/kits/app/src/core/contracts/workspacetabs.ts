import type { WorkspaceTab, WorkspaceTabsSize } from "../workspace-tabs";
/** Caller-owned document tabs; no persistence or close decision is inferred. */
export interface WorkspaceTabsContract {
  /** Accessible name for the workspace tablist. */
  label: string;
  /** Documents in display order, with stable unique ids. */
  items: readonly WorkspaceTab[];
  /** Tab row size relative to Density: `md` (default) is a workspace's row, `sm` and `xs` a tool window's denser strip, `lg` a touch-first workspace. */
  size?: WorkspaceTabsSize;
  /** Selected document; absent or removed selections fall back to the first enabled item. */
  selected?: string | null;
  /** Additional classes on each panel for bounded application layouts. */
  panelClass?: string;
  /** Requests selection without changing document contents. */
  onselectedchange?: (id: string) => void;
  /** Requests closing; the application confirms dirty drafts and removes accepted items. */
  oncloserequest?: (id: string) => void;
  /** Requests a new document from the action beside the tablist. */
  oncreaterequest?: () => void;
  /** Accessible name of the new-document action. */
  createLabel?: string;
  /** Accessible prefix for each close action. */
  closeLabel?: string;
  /** Accessible description for unsaved changes. */
  dirtyLabel?: string;
  /** Accessible description for active execution. */
  busyLabel?: string;
  /** Explanation when no documents are open. */
  emptyLabel?: string;
}
