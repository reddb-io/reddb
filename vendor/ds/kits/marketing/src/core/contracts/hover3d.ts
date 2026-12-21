import type { CardPadding, CardVariant } from "@reddb-io/design-system/base";
/** Portable Hover3D properties shared by native adapters. */
export interface Hover3DContract {
    /**
         * Greatest rotation in degrees on each axis, reached at the card's edge; the card settles flat
         * when the pointer leaves. Defaults to `8`.
         */
    maxTilt?: number;
    /**
         * CSS length for the tilt's `perspective`; smaller values exaggerate the depth. Defaults to
         * `56rem`.
         */
    perspective?: string;
    /** Base Card variant of the tilting surface: `outline` (default) or `plain`. */
    variant?: CardVariant;
    /** Base Card padding step of the tilting surface. Defaults to `md`. */
    padding?: CardPadding;
    /** Extra classes merged onto the tilting Card. */
    cardClass?: string;
    /**
         * Inline style for the wrapper element, appended after the component's own custom properties.
         */
    style?: string;
}
