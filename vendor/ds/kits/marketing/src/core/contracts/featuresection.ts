import type { ImageAsset, SectionHeadingLevel } from "@reddb-io/design-system/base";
import type { FeatureSectionMediaSide } from "../../composites/feature-section.variants";
import type { MarketingSectionSize } from "../models/section-size";
/** Portable FeatureSection properties shared by native adapters. */
export interface FeatureSectionContract {
    /** Visible heading of the section; it also names the section region. */
    title: string;
    /** Muted supporting text under the heading; omitted, none is rendered. */
    description?: string;
    /** Short context line above the heading; omitted, none is rendered. */
    eyebrow?: string;
    /** Heading level of the section title; defaults to `2`. */
    level?: SectionHeadingLevel;
    /**
         * The media as an image the app's pipeline produced, rendered through the Base Image; ignored
         * when a `media` snippet is given.
         */
    image?: ImageAsset;
    /** The `image` is the page's Largest Contentful Paint: fetched eagerly at high priority. */
    priority?: boolean;
    /**
         * Side the media sits on once the section is wide enough: `start` (default) or `end`. When
         * narrow, the media stacks first for `start` and last for `end`.
         */
    mediaSide?: FeatureSectionMediaSide;
    /**
         * The section's size, relative to Density: steps its block inset, the gap between media and
         * story and the section's title role (`xs`, `sm`, `md`, `lg`); defaults to `md`.
         */
    size?: MarketingSectionSize;
}
