import type { MarketingSectionSize } from "../models/section-size";
import type { SectionHeadingLevel } from "@reddb-io/design-system/base";
/** Portable Promotion properties shared by native adapters. */
export interface PromotionContract {
    /**
         * The offer's headline, rendered as the card's heading; it also names the region through
         * `aria-labelledby`.
         */
    title: string;
    /** Optional supporting copy under the title, in muted ink; nothing renders when omitted. */
    description?: string;
    /** Optional short context line above the title. */
    eyebrow?: string;
    /** Heading level (`1` to `6`) of the title; defaults to `2`. */
    level?: SectionHeadingLevel;
    /** Destination and visible label remain business content owned by the caller. */
    href: string;
    /** Visible label of the call-to-action link, which points to `href`. */
    actionLabel: string;
    /**
         * Size relative to Density: steps the copy's inset, the rhythm between copy and action, the
         * title role and the action's size (`xs`, `sm`, `md`, `lg`); defaults to `md`.
         */
    size?: MarketingSectionSize;
    /** Tracking attribute passed through to the action link for caller-owned analytics. */
    "data-track"?: string;
    /** Tracking location attribute passed through to the action link for caller-owned analytics. */
    "data-track-location"?: string;
    /** Tracking label attribute passed through to the action link for caller-owned analytics. */
    "data-track-label"?: string;
}
