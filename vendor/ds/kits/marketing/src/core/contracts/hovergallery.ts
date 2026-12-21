/** Portable HoverGallery properties shared by native adapters. */
export interface HoverGalleryContract {
    /** Accessible name for the gallery and its tab list. */
    label: string;
    /** Selected item value, bindable for consumer-controlled galleries. */
    value?: string;
    /**
         * Direction of the tab list and its arrow-key navigation: `horizontal` (default) or `vertical`.
         */
    orientation?: "horizontal" | "vertical";
}
