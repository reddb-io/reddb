import type { CollectionStateContract } from "@reddb-io/design-system/base";
/** The Density role one row unit is: the md control height, or a row role for a denser list. */
export type VirtualListUnit = "row-2xs" | "row-xs" | "row-sm" | "control-height-md" | "control-height-lg";
/** Portable virtualization properties shared by native adapters; its state follows the shared collection contract. */
export interface VirtualListContract<T> extends CollectionStateContract {
    /** Accessible name of the keyboard-scrollable list region. */
    label: string;
    /** Complete application-owned collection after filtering and ordering. */
    items: readonly T[];
    /** Stable unique identity; changing indices must not change an item's key. */
    rowKey: (item: T) => string;
    /** Fixed row height as a positive multiple of `unit`. */
    rowUnits?: number;
    /** The Density role one row unit is: `control-height-md` (default), or `row-2xs`, `row-xs`, `row-sm` or `control-height-lg`. */
    unit?: VirtualListUnit;
    /** Positive number of rows that fit in the viewport. */
    visibleRows?: number;
    /** Fill the parent's height: the viewport is the space the parent gives, not `visibleRows` rows. */
    fill?: boolean;
    /** Extra rows mounted on each side of the viewport. */
    overscan?: number;
    /** Visible empty-collection message. */
    emptyLabel?: string;
}
