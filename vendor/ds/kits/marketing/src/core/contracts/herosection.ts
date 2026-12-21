import type { MarketingSectionSize } from "../models/section-size";
type HeadingLevel = 1 | 2 | 3 | 4 | 5 | 6;
/** Portable HeroSection properties shared by native adapters. */
export interface HeroSectionContract {
    /** Short context line above the headline. */
    eyebrow: string;
    /**
         * The hero headline, a display-role heading that also names the section through
         * `aria-labelledby`.
         */
    headline: string;
    /** Supporting sentence below the headline, in muted ink. */
    lede: string;
    /** Small caption below the actions that carries the trust or proof line. */
    trustCaption: string;
    /** Heading level (`1` to `6`) of the headline; defaults to `1`. */
    level?: HeadingLevel;
    /**
         * The section's size, relative to Density: steps its block inset, the rhythm between its
         * parts and the headline role (`xs`, `sm`, `md`, `lg`); defaults to `md`.
         */
    size?: MarketingSectionSize;
}
