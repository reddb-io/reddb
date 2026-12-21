import type { MarketingSectionSize } from "../models/section-size";
import type { GridListColumn, SectionHeadingLevel } from "@reddb-io/design-system/base";
/** Portable FeatureGrid properties shared by native adapters. */
export interface FeatureGridContract {
    /** Accessible name when surrounding content does not already name the list. */
    label?: string;
    /** Semantic outline depth for every feature title. */
    level?: SectionHeadingLevel;
    /** Maximum columns (1 to 4); defaults to `3`. The grid steps down on its own width. */
    columns?: GridListColumn;
    /**
         * Size relative to Density: steps the gap between cards, each card's inset and rhythm, and the title role (`xs`, `sm`, `md`, `lg`); defaults to `md`.
         */
    size?: MarketingSectionSize;
}
