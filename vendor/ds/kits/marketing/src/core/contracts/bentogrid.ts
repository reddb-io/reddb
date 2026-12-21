import type { MarketingSectionSize } from "../models/section-size";
/** Portable BentoGrid properties shared by native adapters. */
export interface BentoGridContract {
    /** Optional accessible name when surrounding content does not already name the list. */
    label?: string;
    /**
         * Size relative to Density: steps the gap between tiles and each tile's inset (`xs`, `sm`, `md`, `lg`); defaults to `md`.
         */
    size?: MarketingSectionSize;
}
