import type { MarketingSectionSize } from "../models/section-size";
import type { StatBandItem, StatBandColumns, StatBandLayout } from "../models/statband";
/** Portable StatBand properties shared by native adapters. */
export interface StatBandContract {
    /**
         * The claims to show, in order: each has a stable `id`, a prominent `metric` and the `claim`
         * that supports it.
         */
    stats: readonly StatBandItem[];
    /** Accessible name when surrounding content does not already name the band. */
    label?: string;
    /** Visual relationship between adjacent claims. */
    layout?: StatBandLayout;
    /** Responsive maximum column count. */
    columns?: StatBandColumns;
    /** Add the canonical page-width Container around the claims. */
    contained?: boolean;
    /**
         * Size relative to Density: steps the band's block inset and the gap between claims, or a grid cell's inset, and the metric's type role (`xs`, `sm`, `md`, `lg`); defaults to `md`.
         */
    size?: MarketingSectionSize;
}
