import type { CarouselSlide } from "@reddb-io/design-system/base";
/** Portable PerspectiveCarousel properties shared by native adapters. */
export interface PerspectiveCarouselContract {
    /** Accessible name of the canonical carousel region. */
    label: string;
    /** Caller-owned slides, each drawn inside a canonical Card. */
    slides: readonly CarouselSlide[];
    /** Initially selected zero-based slide index. Defaults to zero. */
    initialIndex?: number;
    /** Opt-in canonical pausable rotation. Off under reduced motion. */
    autoplay?: boolean;
    /** Milliseconds between automatic selections. Defaults to 5000. */
    interval?: number;
    /** Prioritizes only the initial slide's image for Largest Contentful Paint. */
    priority?: boolean;
    /** Message for an empty slide set. */
    emptyLabel?: string;
    /** Classes merged onto every Card surface. */
    cardClass?: string;
}
