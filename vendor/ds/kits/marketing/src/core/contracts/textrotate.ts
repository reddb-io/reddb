import type { TextRotatePhrase } from "../models/textrotate";
/** Portable TextRotate properties shared by native adapters. */
export interface TextRotateContract {
    /** Accessible name for the rotating text region. */
    label: string;
    /**
         * Phrases to cycle through, in order: each has a `label` announced with its position and a
         * `content` snippet that renders it.
         */
    phrases: readonly TextRotatePhrase[];
    /** Zero-based index of the phrase shown first. Defaults to `0`. */
    initialIndex?: number;
    /**
         * Milliseconds between automatic phrase changes, which run only with more than one phrase and
         * pause on interaction or under reduced motion. Defaults to `3000`.
         */
    interval?: number;
    /** Extra classes merged over every phrase's own. */
    phraseClass?: string;
    /** Extra classes merged onto the row that holds the previous, next and pause controls. */
    controlsClass?: string;
}
