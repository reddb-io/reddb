// Collections share one state contract: a list, table, log or
// tree says where its data stands the same way, and keeps its header,
// toolbar and pager while only its body changes.

import type { ContentLoadState } from "./contracts/contentstate";
import type { SkeletonRows } from "./skeleton";

/** Where a collection's data stands. */
export const COLLECTION_STATES = ["loading", "ready", "empty", "error", "refreshing"] as const;
export type CollectionState = (typeof COLLECTION_STATES)[number];

/** The state props every collection takes. */
export interface CollectionStateContract {
  /** Where the data stands. Unset means ready, and empty when there are no items. `refreshing` keeps the items and marks the collection busy; `error` with items keeps them as stale under an alert. */
  state?: CollectionState;
  /** Message shown when the data failed to load. */
  errorMessage?: string;
  /** Visible and accessible label of the retry action. Defaults to Retry. */
  retryLabel?: string;
  /** Skeleton rows shown while loading, at the control-height rhythm. Defaults to 5; `fill` repeats them down to the end of the page or pane. */
  loadingRows?: SkeletonRows;
}

/** What a collection's body shows for its state and item count. */
export interface CollectionView {
  /** The ContentState to render instead of the items, or null to render the items. */
  placeholder: ContentLoadState | null;
  /** Whether the collection is busy (loading or refreshing). */
  busy: boolean;
  /** Whether items are shown although the latest load failed. */
  stale: boolean;
}

export function collectionView(state: CollectionState | undefined, itemCount: number): CollectionView {
  switch (state) {
    case "loading":
      return { placeholder: "loading", busy: true, stale: false };
    case "error":
      return itemCount > 0 ? { placeholder: null, busy: false, stale: true } : { placeholder: "error", busy: false, stale: false };
    case "refreshing":
      return { placeholder: itemCount > 0 ? null : "loading", busy: true, stale: false };
    case "empty":
      return { placeholder: "empty", busy: false, stale: false };
    default:
      return { placeholder: itemCount > 0 ? null : "empty", busy: false, stale: false };
  }
}
