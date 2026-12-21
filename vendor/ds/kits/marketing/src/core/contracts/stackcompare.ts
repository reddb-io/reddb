import type { HeadingLevel } from "@reddb-io/design-system/base";
import type { StackCompareItem } from "../models/stackcompare";
/** Portable StackCompare properties shared by native adapters. */
export interface StackCompareContract {
    /**
         * The conventional multi-system stack, in order; each item's `name` and `detail` render as a
         * term and its description in the first panel.
         */
    fragmented: readonly StackCompareItem[];
    /**
         * The consolidated stack, in the same shape and order, rendered in the emphasised second panel.
         */
    unified: readonly StackCompareItem[];
    /** Heading of the fragmented panel. Defaults to `Fragmented stack`. */
    fragmentedTitle?: string;
    /** Heading of the unified panel. Defaults to `RedDB`. */
    unifiedTitle?: string;
    /**
         * Outline level, 2–6, of both panel headings, so the comparison continues the host page's
         * heading outline instead of skipping a level. Defaults to `3`.
         */
    headingLevel?: Exclude<HeadingLevel, 1>;
    /**
         * Accessible name for the comparison group. Defaults to a sentence built from both panel
         * titles.
         */
    label?: string;
}
