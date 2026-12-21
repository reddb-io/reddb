/** Portable ScrollDeck properties shared by native adapters. */
export interface ScrollDeckContract {
    /** Accessible name for the presentation region. */
    label: string;
    /** Initially current zero-based slide index. */
    initialIndex?: number;
    /** Extra classes merged onto every slide's `section`. */
    slideClass?: string;
    /** Extra classes merged onto the fixed `nav` of slide progress dots. */
    progressClass?: string;
}
