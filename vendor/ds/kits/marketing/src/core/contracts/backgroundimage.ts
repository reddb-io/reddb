import type { ImageSource } from "@reddb-io/design-system/base";

export type BackgroundImageFit = "cover" | "contain";
export type BackgroundImageScrim = "none" | "subtle" | "strong";
/** Portable BackgroundImage properties shared by native adapters. */
export interface BackgroundImageContract {
    /** How the image fills its background boundary. */
    fit?: BackgroundImageFit;
    /** CSS object-position value used to keep the subject in frame. */
    focal?: string;
    /** Theme-aware overlay strength for text layered above the image. */
    scrim?: BackgroundImageScrim;
    /** Width divided by height for the background region. Defaults to 16:9. */
    ratio?: number;
    /** Optional minimum block size for the background region. */
    minHeight?: string;
    /**
         * Optional `<picture>` sources tried in order before the fallback `<img>` (AVIF, WebP, or
         * art-directed media crops). Omitted, renders a bare `<img>`.
         */
    sources?: readonly ImageSource[];
    /**
         * The image is the page's Largest Contentful Paint: fetched eagerly at high priority and decoded
         * synchronously. Defaults to `false` — lazy loading and async decoding.
         */
    priority?: boolean;
    /** Extra classes merged onto the `img` element itself. */
    imageClass?: string;
}
