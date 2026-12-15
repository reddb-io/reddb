import type { CollectionStateContract, TimelineItem } from "@reddb-io/design-system/base";

type ActivityFeedItem = TimelineItem;
/** Portable ActivityFeed properties shared by native adapters; its state follows the shared collection contract (ADR 0056). */
export interface ActivityFeedContract extends CollectionStateContract {
/** Status announced while previously loaded items remain visible. Defaults to Refreshing. */
    refreshingLabel?: string;
/** Caller-owned activity in chronological display order. */
    items: readonly ActivityFeedItem[];
/** Accessible name for this activity stream. */
    label?: string;
}
