import type { CardPadding, CardVariant } from "@reddb-io/design-system/base";
/** Portable FlipCard properties shared by native adapters. */
export interface FlipCardContract {
    /** Accessible name of this reversible card. */
    label: string;
    /** Bindable visible side; true shows the details. Defaults to false. */
    flipped?: boolean;
    /** Text of the persistent control when the overview is visible. */
    flipLabel?: string;
    /** Text of the same control when the details are visible. */
    returnLabel?: string;
    /** Disables user flipping while preserving the current content. */
    disabled?: boolean;
    /** Canonical Card edge treatment; defaults to outline. */
    variant?: CardVariant;
    /** Canonical Card Density inset; defaults to md. */
    padding?: CardPadding;
    /** Classes merged onto both canonical Card surfaces. */
    cardClass?: string;
}
