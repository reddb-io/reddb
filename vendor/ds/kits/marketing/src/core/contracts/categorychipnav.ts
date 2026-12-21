import type { CategoryChipItem } from "../models/categorychip";
/** Portable CategoryChipNav properties shared by native adapters. */
export interface CategoryChipNavContract {
    /** Accessible name for the navigation landmark, so it is told apart from other navigations. */
    label: string;
    /** Categories in display order, each a `CategoryChip` in a horizontally scrollable list. */
    items: readonly CategoryChipItem[];
}
