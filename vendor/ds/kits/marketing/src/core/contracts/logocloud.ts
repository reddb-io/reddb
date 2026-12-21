import type { MarketingSectionSize } from "../models/section-size";
import type { GridListColumn } from "@reddb-io/design-system/base";
/** Portable LogoCloud properties shared by native adapters. */
export interface LogoCloudContract {
    /** Accessible name for this collection of organizations. */
    label: string;
    /**
         * Maximum columns of the logo grid, `1` to `4`; it steps down on narrow containers. Defaults to
         * `4`.
         */
    columns?: GridListColumn;
    /**
         * Size relative to Density: steps the gap between logos and the block inset around each mark (`xs`, `sm`, `md`, `lg`); defaults to `md`.
         */
    size?: MarketingSectionSize;
}
