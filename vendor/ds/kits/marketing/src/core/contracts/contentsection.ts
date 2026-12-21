import type { SectionHeadingLevel } from "@reddb-io/design-system/base";
import type { MarketingSectionSize } from "../models/section-size";
/** Portable ContentSection properties shared by native adapters. */
export interface ContentSectionContract {
    /** Visible heading of the section; it also names the section region (`aria-labelledby`). */
    title: string;
    /** Muted supporting paragraph under the title; omitted, none is rendered. */
    description?: string;
    /** Optional caller-owned context preceding the heading. */
    eyebrow?: string;
    /** Semantic outline depth, independent from the stable visual treatment. */
    level?: SectionHeadingLevel;
    /**
         * The section's size, relative to Density: steps its block inset, the rhythm between its
         * parts and its title role (`xs`, `sm`, `md`, `lg`); defaults to `md`, the section inset.
         */
    size?: MarketingSectionSize;
}
