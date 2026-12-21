import type { ImageAsset } from "@reddb-io/design-system/base";
import type { HeroEyebrowStyle, HeroMediaSpan, HeroMediaFrame, HeroScale, HeroSize } from "../models/hero";
const HERO_LEVELS = [1, 2, 3, 4, 5, 6] as const;
type HeroLevel = (typeof HERO_LEVELS)[number];
/** Portable Hero properties shared by native adapters. */
export interface HeroContract {
    /**
         * Heading text of the Hero; it also names the section through `aria-labelledby`, and
         * `titleContent` replaces how it is drawn when given.
         */
    title: string;
    /**
         * Optional supporting copy below the title, in muted ink at a readable measure; nothing renders
         * when omitted.
         */
    description?: string;
    /** Optional caller-owned context above the title. */
    eyebrow?: string;
    /** Visual treatment for the optional context line. */
    eyebrowStyle?: HeroEyebrowStyle;
    /** Semantic outline depth; visual emphasis remains the Hero's. */
    level?: HeroLevel;
    /**
         * The media as an image the app's pipeline produced, rendered through the Base Image; ignored
         * when a `media` snippet is given.
         */
    image?: ImageAsset;
    /** The `image` is the page's Largest Contentful Paint: fetched eagerly at high priority. */
    priority?: boolean;
    /** Width allocated to side or inline media; existing side media defaults to half. */
    mediaSpan?: HeroMediaSpan;
    /** Whether the Hero adds a rounded clipping frame around caller-owned media. */
    mediaFrame?: HeroMediaFrame;
    /** Visual emphasis only; semantic heading depth remains controlled by `level`. */
    scale?: HeroScale;
    /**
         * The Hero's size, relative to Density: steps its block inset and the gap between copy and
         * media (`xs`, `sm`, `md`, `lg`); defaults to `md`, the section inset.
         */
    size?: HeroSize;
}
