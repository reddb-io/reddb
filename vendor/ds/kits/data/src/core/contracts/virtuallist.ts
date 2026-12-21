import type { CollectionStateContract } from "@reddb-io/design-system/base";
import type { VirtualListSize } from "../../virtual-list.variants";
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
    /** One row unit, relative to Density: `"xs"` row-xs, `"sm"` row-sm, `"md"` (default) the md control, `"lg"` the lg control. */
    size?: VirtualListSize;
    /** The Density role one row unit is, over `size`: `row-2xs`, `row-xs`, `row-sm`, `control-height-md` or `control-height-lg`. Omitted, the size's. */
    unit?: VirtualListUnit;
    /** Positive number of rows that fit in the viewport. */
    visibleRows?: number;
    /** Fill the parent's height: the viewport is the space the parent gives, not `visibleRows` rows. */
    fill?: boolean;
    /** Cast the scroll shadow from the region's top edge once one row has passed under it, as a sticky header does. None at rest. */
    scrollShadow?: boolean;
    /** Extra rows mounted on each side of the viewport. */
    overscan?: number;
    /** Visible empty-collection message. */
    emptyLabel?: string;
}
