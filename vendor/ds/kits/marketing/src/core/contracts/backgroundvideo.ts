import type { VideoObjectInput } from "../../structured-data";

/** Portable BackgroundVideo properties shared by native adapters. */
export interface BackgroundVideoContract {
    /** Request playback when the reader has not asked for reduced motion. */
    autoplay?: boolean;
    /** Width divided by height for the background region. Defaults to 16:9. */
    ratio?: number;
    /** Optional minimum block size for the background region. */
    minHeight?: string;
    /** Extra classes merged onto the `video` element itself. */
    videoClass?: string;
    /** Opt in to emitting a schema.org `VideoObject` JSON-LD block inline. Defaults to off. */
    structuredData?: VideoObjectInput;
}
